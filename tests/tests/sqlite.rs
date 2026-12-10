#![cfg(feature = "sqlite")]

use toasty_driver_sqlite::{JournalMode, Sqlite};

struct SqliteSetup;

impl SqliteSetup {
    fn new() -> Self {
        SqliteSetup
    }
}

#[async_trait::async_trait]
impl toasty_driver_integration_suite::Setup for SqliteSetup {
    fn driver(&self) -> Box<dyn toasty_core::driver::Driver> {
        Box::new(toasty_driver_sqlite::Sqlite::in_memory())
    }

    async fn delete_table(&self, _name: &str) {
        // There is no need to delete anything since the driver operates in-memory
    }
}

// Generate all driver tests
toasty_driver_integration_suite::generate_driver_tests!(
    SqliteSetup::new(),
    native_decimal: false,
    bigdecimal_implemented: false,
    decimal_arbitrary_precision: false,
    native_timestamp: false,
    native_date: false,
    native_time: false,
    native_datetime: false,
    native_cidr: false,
    native_inet: false,
    native_macaddr: false,
    native_macaddr8: false,
    native_ilike: false,
    native_json: false,
    native_jsonb: false,
    native_array: false,
    native_enum: false,
    insert_values_unnest: false,
    vec_scalar: true,
    unique_list_index: false,
    document_collections: true,
    vec_remove: false,
    vec_pop: false,
    vec_remove_at: false,
    test_connection_pool: false,
);

#[derive(Debug, toasty::Model)]
struct PoolItem {
    #[key]
    #[auto]
    id: i64,
}

/// In-memory SQLite forces `max_connections = 1`; verify the driver cap
/// overrides a larger user-requested pool size.
#[tokio::test]
async fn in_memory_caps_user_max_pool_size() {
    let db = toasty::Db::builder()
        .models(toasty::models!(PoolItem))
        .max_pool_size(16)
        .build(toasty_driver_sqlite::Sqlite::in_memory())
        .await
        .unwrap();

    assert_eq!(db.pool().status().max_size, 1);
}

#[tokio::test]
async fn auto_i64_key_uses_sqlite_integer_storage_type() {
    let db = toasty::Db::builder()
        .models(toasty::models!(PoolItem))
        .build(toasty_driver_sqlite::Sqlite::in_memory())
        .await
        .unwrap();

    let id = &db.schema().db.tables[0].columns[0];

    assert_eq!(id.storage_ty, toasty::schema::db::Type::Integer(8));
    assert!(id.auto_increment);
}

#[derive(Debug, toasty::Model)]
struct LockItem {
    #[key]
    #[auto]
    id: i64,

    name: String,

    #[version]
    version: u64,
}

#[derive(Debug, toasty::Model)]
struct ResetItem {
    #[key]
    #[auto]
    id: i64,

    name: String,

}

/// Two `Db`s on one file in rollback-journal mode, each with a single pooled
/// connection that never waits for a lock, so a blocked COMMIT fails at once
/// with SQLITE_BUSY.
async fn writer_and_reader(path: &std::path::Path) -> (toasty::Db, toasty::Db) {
    let build = || async {
        toasty::Db::builder()
            .models(toasty::models!(LockItem))
            .max_pool_size(1)
            .build(
                toasty_driver_sqlite::Sqlite::open(path)
                    .journal_mode(toasty_driver_sqlite::JournalMode::Delete)
                    .busy_timeout(std::time::Duration::ZERO),
            )
            .await
            .unwrap()
    };
    let writer = build().await;
    writer.push_schema().await.unwrap();
    (writer, build().await)
}

/// An open read transaction holds a SHARED lock, so another connection's
/// COMMIT can't get the EXCLUSIVE lock it needs. SQLite then keeps that
/// connection's transaction open.
async fn hold_read_lock(reader: &mut toasty::Db) -> toasty::Transaction<'_> {
    let mut tx = reader.transaction().await.unwrap();
    LockItem::all().exec(&mut tx).await.unwrap();
    tx
}

fn assert_locked<T: std::fmt::Debug>(res: toasty::Result<T>) {
    let err = res.expect_err("COMMIT should fail while the reader holds its lock");
    assert!(
        err.to_string().contains("locked"),
        "unexpected error: {err}"
    );
}

async fn names(db: &mut toasty::Db) -> Vec<String> {
    let mut names: Vec<_> = LockItem::all()
        .exec(db)
        .await
        .unwrap()
        .into_iter()
        .map(|item| item.name)
        .collect();
    names.sort();
    names
}

/// A plan transaction whose COMMIT fails is rolled back, so its connection
/// goes back to the pool in autocommit.
#[tokio::test]
async fn failed_plan_commit_rolls_back() {
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, mut reader) = writer_and_reader(&dir.path().join("app.db")).await;

    let tx = hold_read_lock(&mut reader).await;
    // Two creates run as one plan transaction.
    assert_locked(
        toasty::batch((LockItem::create().name("a"), LockItem::create().name("b")))
            .exec(&mut writer)
            .await
            .map(|(_, _): (LockItem, LockItem)| ()),
    );
    tx.commit().await.unwrap();

    let _: (LockItem, LockItem) =
        toasty::batch((LockItem::create().name("c"), LockItem::create().name("d")))
            .exec(&mut writer)
            .await
            .unwrap();
    assert_eq!(names(&mut reader).await, ["c", "d"]);
}

/// A standalone read-modify-write (a versioned update) whose COMMIT fails is
/// rolled back, so its connection goes back to the pool in autocommit.
#[tokio::test]
async fn failed_read_modify_write_commit_rolls_back() {
    let dir = tempfile::tempdir().unwrap();
    let (mut writer, mut reader) = writer_and_reader(&dir.path().join("app.db")).await;
    let mut item = toasty::create!(LockItem { name: "a" })
        .exec(&mut writer)
        .await
        .unwrap();

    let tx = hold_read_lock(&mut reader).await;
    assert_locked(item.update().name("b").exec(&mut writer).await);
    tx.commit().await.unwrap();

    item.update().name("c").exec(&mut writer).await.unwrap();
    assert_eq!(names(&mut reader).await, ["c"]);
}
async fn build_file_db(driver: Sqlite) -> toasty::Db {
    toasty::Db::builder()
        .models(toasty::models!(ResetItem))
        .build(driver)
        .await
        .unwrap()
}

/// Deleting the database file fails on Windows while the pool holds an idle
/// connection open (`ERROR_SHARING_VIOLATION`), and on POSIX the pooled
/// connections would keep writing to the unlinked file. `reset_db` clears the
/// schema in place instead.
#[tokio::test]
async fn reset_db_succeeds_with_an_idle_pooled_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reset.db");

    let mut db = build_file_db(Sqlite::open(&path)).await;
    db.push_schema().await.unwrap();
    toasty::create!(ResetItem { name: "Alice" })
        .exec(&mut db)
        .await
        .unwrap();

    // The pool keeps a connection open to the file, which is what made the
    // old `remove_file` implementation fail on Windows.
    assert!(db.pool().status().available >= 1);

    db.reset_db().await.unwrap();

    // The same handle still works, but the tables are gone.
    ResetItem::all()
        .exec(&mut db)
        .await
        .expect_err("reset_db should drop every table");
    assert!(path.exists(), "reset_db must not unlink the database file");

    // The pool is usable again, and AUTOINCREMENT starts over.
    db.push_schema().await.unwrap();
    let item = toasty::create!(ResetItem { name: "Bob" })
        .exec(&mut db)
        .await
        .unwrap();
    assert_eq!(item.id, 1);
}

/// `reset_db` also has to work when the database is in WAL mode, where the
/// `-wal` sidecar holds not-yet-checkpointed pages.
#[tokio::test]
async fn reset_db_works_in_wal_mode() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal.db");

    let mut db = build_file_db(Sqlite::open(&path).journal_mode(JournalMode::Wal)).await;
    db.push_schema().await.unwrap();
    toasty::create!(ResetItem { name: "Alice" })
        .exec(&mut db)
        .await
        .unwrap();

    db.reset_db().await.unwrap();

    ResetItem::all()
        .exec(&mut db)
        .await
        .expect_err("reset_db should drop every table");
}
