use rand::{RngExt, distr::Alphanumeric};
use sqlx::postgres::Postgres;
use sqlx::{FromRow, Pool, query, query_as};

#[derive(Clone, Debug, Eq, PartialEq, FromRow)]
pub struct User {
    pub id: i64,
    pub handle: String,
    pub stream_key: String,
    pub admin: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Session {
    id: i64,
    pub user: User,
    pub token: String,
    pub created: chrono::NaiveDateTime,
    pub updated: chrono::NaiveDateTime,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RtmpReceiver {
    pub id: i64,
    pub display_name: String,
    pub twitch_key: String,
}

pub fn generate_token() -> String {
    const KEY_LENGTH: usize = 128;
    let mut rng = rand::rng();

    (0..KEY_LENGTH)
        .map(|_| rng.sample(Alphanumeric) as char)
        .collect::<String>()
}

pub async fn migrate(pool: &Pool<Postgres>) -> Result<(), sqlx::Error> {
    query(
        r#"
CREATE TABLE IF NOT EXISTS users
(
    id         BIGSERIAL PRIMARY KEY,
    handle     TEXT      NOT NULL,
    stream_key TEXT      NOT NULL,
    admin      BOOLEAN   NOT NULL DEFAULT false,
    UNIQUE (handle)
);
    "#,
    )
    .execute(pool)
    .await?;

    query(r#"CREATE UNIQUE INDEX IF NOT EXISTS user_handle ON users (handle);"#)
        .execute(pool)
        .await?;

    query(r#"CREATE UNIQUE INDEX IF NOT EXISTS user_stream_key ON users (stream_key);"#)
        .execute(pool)
        .await?;

    query(
        r#"
CREATE TABLE IF NOT EXISTS sessions
(
    id         BIGSERIAL PRIMARY KEY,
    user_id    BIGSERIAL REFERENCES users(id),
    token      TEXT      NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
    "#,
    )
    .execute(pool)
    .await?;

    query(r#"CREATE UNIQUE INDEX IF NOT EXISTS session_token ON sessions (token);"#)
        .execute(pool)
        .await?;

    query(r#"CREATE UNIQUE INDEX IF NOT EXISTS session_created ON sessions (created_at);"#)
        .execute(pool)
        .await?;

    query(r#"CREATE UNIQUE INDEX IF NOT EXISTS session_updated ON sessions (updated_at);"#)
        .execute(pool)
        .await?;

    query(
        r#"
CREATE TABLE IF NOT EXISTS rtmp_receivers
(
    id           BIGSERIAL PRIMARY KEY,
    display_name TEXT      NOT NULL,
    twitch_key   TEXT      NOT NULL
);
    "#,
    )
    .execute(pool)
    .await?;

    query(
        r#"
CREATE TABLE IF NOT EXISTS layouts
(
    id            BIGSERIAL PRIMARY KEY,
    display_name  TEXT      NOT NULL,
    subscriptions SMALLINT  NOT NULL
);
    "#,
    )
    .execute(pool)
    .await?;

    query(
        r#"
CREATE TABLE IF NOT EXISTS layout_subscriptions
(
    id        BIGSERIAL PRIMARY KEY,
    layout_id BIGSERIAL REFERENCES layouts(id),
    width     SMALLINT NOT NULL,
    height    SMALLINT NOT NULL,
    x_pos     SMALLINT NOT NULL,
    y_pos     SMALLINT NOT NULL
);
    "#,
    )
    .execute(pool)
    .await?;

    Ok(())
}

impl User {
    pub async fn create(pool: &Pool<Postgres>, handle: &String) -> Result<Self, sqlx::Error> {
        if let Some(user) = Self::by_handle(&pool, &handle).await? {
            return Ok(user);
        }

        let key = generate_token();
        let tx = pool.begin().await?;
        let user = query!(
            r#"
INSERT INTO users(handle, stream_key, admin)
VALUES($1, $2, false)
RETURNING id, handle, stream_key, admin;"#,
            handle,
            key,
        )
        .fetch_one(pool)
        .await
        .map(|res| Self {
            id: res.id,
            handle: res.handle,
            stream_key: res.stream_key,
            admin: res.admin,
        })?;
        tx.commit().await?;
        Ok(user)
    }

    pub async fn delete(pool: &Pool<Postgres>, id: i64) -> Result<(), sqlx::Error> {
        let tx = pool.begin().await?;
        query!(
            r#"
    DELETE FROM users
    WHERE id=$1;
            "#,
            id
        )
        .execute(pool)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn all(pool: &Pool<Postgres>) -> Result<Vec<Self>, sqlx::Error> {
        let users: Vec<Self> = query_as(
            r#"
SELECT id, handle, stream_key, admin
FROM users
            "#,
        )
        .fetch_all(pool)
        .await?;
        Ok(users)
    }

    pub async fn by_id(pool: &Pool<Postgres>, id: i64) -> Result<Option<Self>, sqlx::Error> {
        query!(
            r#"
SELECT id, handle, stream_key, admin
FROM users
WHERE id=$1;
        "#,
            id
        )
        .fetch_optional(pool)
        .await
        .map(|r| {
            r.map(|res| Self {
                id: res.id,
                handle: res.handle,
                stream_key: res.stream_key,
                admin: res.admin,
            })
        })
    }

    pub async fn by_stream_key(
        pool: &Pool<Postgres>,
        stream_key: &String,
    ) -> Result<Option<Self>, sqlx::Error> {
        query!(
            r#"
SELECT id, handle, stream_key, admin
FROM users
WHERE stream_key=$1;
        "#,
            stream_key
        )
        .fetch_optional(pool)
        .await
        .map(|r| {
            r.map(|res| Self {
                id: res.id,
                handle: res.handle,
                stream_key: res.stream_key,
                admin: res.admin,
            })
        })
    }

    pub async fn by_handle(
        pool: &Pool<Postgres>,
        handle: &String,
    ) -> Result<Option<Self>, sqlx::Error> {
        query!(
            r#"
SELECT id, handle, stream_key, admin
FROM users
WHERE handle=$1;
        "#,
            handle
        )
        .fetch_optional(pool)
        .await
        .map(|r| {
            r.map(|res| Self {
                id: res.id,
                handle: res.handle,
                stream_key: res.stream_key,
                admin: res.admin,
            })
        })
    }

    pub async fn save(&self, pool: &Pool<Postgres>) -> Result<(), sqlx::Error> {
        let tx = pool.begin().await?;
        query!(
            r#"
UPDATE users
SET handle=$2, stream_key=$3, admin=$4
WHERE id=$1;
            "#,
            self.id,
            self.handle,
            self.stream_key,
            self.admin
        )
        .execute(pool)
        .await
        .and_then(|_| Ok(()))?;
        tx.commit().await
    }
}

impl Session {
    pub async fn create(pool: &Pool<Postgres>, user: &User) -> Result<Self, sqlx::Error> {
        let user = user.clone();
        let token = generate_token();

        let tx = pool.begin().await?;
        let session = query!(
            r#"
INSERT INTO sessions(user_id, token)
VALUES($1, $2)
RETURNING id, token, created_at, updated_at;"#,
            user.id,
            token,
        )
        .fetch_one(pool)
        .await
        .map(|res| Self {
            id: res.id,
            user: user,
            token: res.token,
            created: res.created_at,
            updated: res.updated_at,
        })?;
        tx.commit().await?;
        Ok(session)
    }

    pub async fn by_token(
        pool: &Pool<Postgres>,
        token: &String,
    ) -> Result<Option<Self>, sqlx::Error> {
        query!(r#"
SELECT sessions.id AS sid, sessions.token AS token, sessions.created_at AS created, sessions.updated_at AS updated,
       users.id AS uid, users.handle AS handle, users.stream_key AS key, users.admin AS admin
FROM sessions
LEFT JOIN users
       ON users.id = sessions.user_id
WHERE sessions.token=$1
        "#,
        token)
            .fetch_optional(pool)
            .await
            .map(|r| r.map(|res| {
                Self {
                    id: res.sid,
                    user: User {
                        id: res.uid,
                        handle: res.handle,
                        stream_key: res.key,
                        admin: res.admin
                    },
                    token: res.token,
                    created: res.created,
                    updated: res.updated,
                }
            }))
    }

    pub async fn update(&self, pool: &Pool<Postgres>) -> Result<(), sqlx::Error> {
        let tx = pool.begin().await?;
        query!(
            r#"
UPDATE sessions
SET updated_at = NOW()
WHERE id=$1;
            "#,
            self.id
        )
        .execute(pool)
        .await
        .and_then(|_| Ok(()))?;
        tx.commit().await
    }

    pub async fn purge(pool: &Pool<Postgres>) -> Result<(), sqlx::Error> {
        let tx = pool.begin().await?;
        query!(
            r#"
DELETE FROM sessions
WHERE created_at < (NOW() - INTERVAL '1 DAY')
   OR updated_at < (NOW() - INTERVAL '4 HOUR');
            "#
        )
        .execute(pool)
        .await?;
        tx.commit().await?;

        Ok(())
    }
}

impl RtmpReceiver {
    pub async fn create(
        pool: &Pool<Postgres>,
        user: &User,
        twitch_key: &String,
    ) -> Result<Self, sqlx::Error> {
        let user = user.clone();
        let tx = pool.begin().await?;
        let session = query!(
            r#"
INSERT INTO rtmp_receivers(display_name, twitch_key)
VALUES($1, $2)
RETURNING id, display_name, twitch_key;"#,
            format!("{}'s Twitch", user.handle),
            twitch_key
        )
        .fetch_one(pool)
        .await
        .map(|res| Self {
            id: res.id,
            display_name: res.display_name,
            twitch_key: res.twitch_key,
        })?;
        tx.commit().await?;
        Ok(session)
    }

    pub async fn get(pool: &Pool<Postgres>, id: &i64) -> Result<Option<Self>, sqlx::Error> {
        query!(
            r#"
SELECT id, display_name, twitch_key
FROM rtmp_receivers
WHERE rtmp_receivers.id=$1;
        "#,
            id
        )
        .fetch_optional(pool)
        .await
        .map(|r| {
            r.map(|res| Self {
                id: res.id,
                display_name: res.display_name,
                twitch_key: res.twitch_key,
            })
        })
    }

    pub async fn all(pool: &Pool<Postgres>) -> Result<Vec<Self>, sqlx::Error> {
        let rows = query!(
            r#"
SELECT id, display_name, twitch_key
FROM rtmp_receivers;
        "#,
        )
        .fetch_all(pool)
        .await?;

        let mut receivers: Vec<Self> = vec![];
        for res in rows {
            receivers.push(Self {
                id: res.id,
                display_name: res.display_name,
                twitch_key: res.twitch_key,
            });
        }
        Ok(receivers)
    }
}
