#![feature(unix_mkfifo)]

use sqlx::Pool;
use sqlx::postgres::{PgPoolOptions, Postgres};
use tokio::signal::ctrl_c;
use tokio::sync::broadcast::{Receiver, channel};
use tokio::time::{Duration, sleep};

pub mod configuration;
pub mod db;
pub mod stream;
pub mod twitch;
pub mod views;

mod routes;

use crate::db::Session;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = configuration::options()?;

    let db_user = config.database.username;
    let db_pass = config.database.password;
    let db_host = config.database.host;
    let db_port = config.database.port;
    let db_name = config.database.database;
    let db_url = format!(
        "postgres://{}:{}@{}:{}/{}",
        db_user, db_pass, db_host, db_port, db_name
    );

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await?;
    db::migrate(&pool).await?;

    let (tx, rx1) = channel::<()>(1);
    let purge_pool = pool.clone();
    let session_purge = tokio::spawn(async move { session_purger(purge_pool, rx1).await });

    let redirect_base = format!("/{}", config.core.prefix.as_str());
    let bind: [u8; 4] = if config.core.local_only {
        [127, 0, 0, 1]
    } else {
        [0, 0, 0, 0]
    };

    let tracker = stream::Tracker::new(config.core.offline_video.clone());

    let server = warp::serve(routes::routes(
        pool.clone(),
        tracker.clone(),
        config.core.hostname.clone(),
        redirect_base,
        config.core.client_id.clone(),
        config.core.secret.clone(),
        config.core.primary_admin.clone(),
    ))
    .bind((bind, config.core.port))
    .await
    .graceful(async move {
        println!(
            "Server running on {}.{}.{}.{}:{}",
            bind[0], bind[1], bind[2], bind[3], config.core.port
        );
        ctrl_c().await.expect("Failed to listen for CTRL-C");
        let _ = tx.send(());
    })
    .run();
    server.await;
    let _ = session_purge.await;

    Ok(())
}

async fn session_purger(pool: Pool<Postgres>, mut shutdown: Receiver<()>) {
    let interval = Duration::from_millis(60000);

    loop {
        tokio::select! {
            _ = sleep(interval) => {
                let _ = Session::purge(&pool).await;
        },
            _ = (shutdown.recv()) => break,
        }
    }
}
