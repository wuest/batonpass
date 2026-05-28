use std::io::Write;
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

use std::collections::HashMap;
use std::convert::Infallible;

use anyhow::Result;
use http::{StatusCode, header};
use sqlx::Pool;
use sqlx::postgres::Postgres;
use warp::{Filter, Rejection, http::Response};

use crate::db;
use crate::stream;
use crate::twitch;
use crate::views;

#[derive(Debug)]
struct NotLoggedIn;
#[derive(Debug)]
struct NotAuthorized;
#[derive(Debug)]
struct SQLFailure;
#[derive(Debug)]
struct PublishNotAuthorized;
#[derive(Debug)]
struct UserNotFound;
#[derive(Debug)]
struct RtmpReceiverNotFound;

impl warp::reject::Reject for NotLoggedIn {}
impl warp::reject::Reject for NotAuthorized {}
impl warp::reject::Reject for SQLFailure {}
impl warp::reject::Reject for PublishNotAuthorized {}
impl warp::reject::Reject for UserNotFound {}
impl warp::reject::Reject for RtmpReceiverNotFound {}

const APP: &str = "batonpass";

pub fn routes(
    pool: Pool<Postgres>,
    clients: stream::Tracker,
    hostname: String,
    prefix: String,
    client_id: String,
    secret: String,
    primary_admin: String,
) -> impl Filter<Extract = impl warp::Reply, Error = Infallible> + Clone {
    let redirect_uri = match prefix.as_str() {
        "/" => format!("{}", hostname),
        path => format!("{}{}", hostname, path),
    };
    let validation_redirect_uri = format!("{}/twitch", &redirect_uri);
    let rtmp_app = match hostname.split_once("://") {
        None => "rtmp://localhost",
        Some((_, domain)) => domain,
    };
    let redirection_uri = format!(
        "https://id.twitch.tv/oauth2/authorize?response_type=code&force_verify=true&client_id={}&redirect_uri={}&scope=user:read:email",
        client_id.as_str(),
        &validation_redirect_uri,
    );

    root(pool.clone(), prefix.clone(), clients.clone())
        .or(obs_profile_main(pool.clone(), rtmp_app.to_string()))
        .or(user_add(pool.clone(), prefix.clone()))
        .or(user_del(pool.clone(), prefix.clone()))
        .or(user_status(pool.clone(), prefix.clone(), clients.clone()))
        .or(rtmp_receiver_status(
            pool.clone(),
            prefix.clone(),
            clients.clone(),
        ))
        .or(rtmp_receiver_go_live(
            pool.clone(),
            prefix.clone(),
            clients.clone(),
        ))
        .or(rtmp_receiver_cut(
            pool.clone(),
            prefix.clone(),
            clients.clone(),
        ))
        .or(rtmp_receiver_subscribe(
            pool.clone(),
            prefix.clone(),
            clients.clone(),
        ))
        .or(rtmp_receiver_unsubscribe(
            pool.clone(),
            prefix.clone(),
            clients.clone(),
        ))
        .or(twitch_authentication(
            pool.clone(),
            prefix.clone(),
            validation_redirect_uri.clone(),
            client_id.clone(),
            secret.clone(),
            primary_admin.clone(),
        ))
        .or(on_publish(pool.clone(), clients.clone()))
        .or(on_unpublish(pool.clone(), clients.clone()))
        .recover(move |rejection: Rejection| {
            handle_rejections(redirection_uri.to_string(), rejection)
        })
}

fn html() -> warp::http::response::Builder {
    Response::builder().header("content-type", "text/html")
}

pub fn zip(filename: &String) -> warp::http::response::Builder {
    let disposition = format!("attachment; filename=\"{}\"", filename);
    Response::builder()
        .header("content-type", "application/zip")
        .header("Content-Disposition", disposition)
}

fn set_token(token: String, redirect_uri: String) -> warp::http::response::Builder {
    Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header(header::LOCATION, redirect_uri)
        .header(header::SET_COOKIE, format!("session={};", &token))
}

fn redirect(url: &str) -> warp::http::response::Builder {
    Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header(header::LOCATION, url)
}

/* Rejection handlers */
async fn handle_rejections(
    redirection_uri: String,
    rejection: Rejection,
) -> Result<impl warp::Reply, Infallible> {
    if let Some(_) = rejection.find::<NotLoggedIn>() {
        Ok(redirect(redirection_uri.as_str()).body("Please log in with Twitch"))
    } else {
        eprintln!("Unhandled rejection: {:?}", rejection);
        Ok(Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body("Encountered an unrecoverable error"))
    }
}

/* Route combinators */
fn with_pool(
    pool: Pool<Postgres>,
) -> impl Filter<Extract = (Pool<Postgres>,), Error = Infallible> + Clone {
    warp::any().map(move || pool.clone())
}

fn with_auth_token() -> impl Filter<Extract = (Option<String>,), Error = Infallible> + Clone {
    warp::any()
        .and(warp::cookie::optional::<String>("session"))
        .map(move |token: Option<String>| token.clone())
}

fn with_tracker(
    clients: stream::Tracker,
) -> impl Filter<Extract = (stream::Tracker,), Error = Infallible> + Clone {
    warp::any().map(move || clients.clone())
}

fn with_redirect_uri(
    redirect_uri: String,
) -> impl Filter<Extract = (String,), Error = Infallible> + Clone {
    warp::any().map(move || redirect_uri.clone())
}

/* Helpers */
async fn logged_in_session(
    pool: &Pool<Postgres>,
    token: &Option<String>,
) -> Result<db::Session, warp::Rejection> {
    if let Some(token) = token {
        match db::Session::by_token(&pool, token).await {
            Err(e) => {
                eprintln!("SQL failure: {:?}", e);
                Err(SQLFailure.into())
            }
            Ok(None) => Err(NotLoggedIn.into()),
            Ok(Some(session)) => match session.update(&pool).await {
                Err(_) => {
                    // Can occur when an update precisely follows a session deletion
                    Err(NotLoggedIn.into())
                }
                Ok(()) => Ok(session),
            },
        }
    } else {
        Err(NotLoggedIn.into())
    }
}

async fn fetch_authorized_user(
    pool: &Pool<Postgres>,
    primary_admin: String,
    handle: String,
) -> Result<db::User, warp::Rejection> {
    match db::User::by_handle(&pool, &handle).await {
        Ok(Some(user)) => Ok(user),
        Ok(None) => {
            if handle == *primary_admin {
                match db::User::create(&pool, &handle).await {
                    Ok(mut user) => {
                        user.admin = true;
                        match user.save(&pool).await {
                            Ok(_) => Ok(user),
                            Err(e) => {
                                eprintln!("SQL failure: {:?}", e);
                                Err(SQLFailure.into())
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("SQL failure: {:?}", e);
                        Err(SQLFailure.into())
                    }
                }
            } else {
                Err(NotAuthorized.into())
            }
        }
        Err(e) => {
            eprintln!("SQL failure: {:?}", e);
            Err(SQLFailure.into())
        }
    }
}

async fn fetch_all_users(pool: &Pool<Postgres>) -> Result<Vec<db::User>, warp::Rejection> {
    match db::User::all(&pool).await {
        Ok(u) => Ok(u),
        Err(e) => {
            eprintln!("SQL failure: {:?}", e);
            Err(SQLFailure.into())
        }
    }
}

async fn fetch_user(pool: &Pool<Postgres>, handle: &String) -> Result<db::User, warp::Rejection> {
    match db::User::by_handle(&pool, handle).await {
        Ok(Some(u)) => Ok(u),
        Ok(None) => Err(UserNotFound.into()),
        Err(e) => {
            eprintln!("SQL failure: {:?}", e);
            Err(SQLFailure.into())
        }
    }
}

async fn fetch_all_rtmp_receivers(
    pool: &Pool<Postgres>,
) -> Result<Vec<db::RtmpReceiver>, warp::Rejection> {
    match db::RtmpReceiver::all(&pool).await {
        Ok(u) => Ok(u),
        Err(e) => {
            eprintln!("SQL failure: {:?}", e);
            Err(SQLFailure.into())
        }
    }
}

async fn fetch_rtmp_receiver(
    pool: &Pool<Postgres>,
    id: &i64,
) -> Result<db::RtmpReceiver, warp::Rejection> {
    match db::RtmpReceiver::get(&pool, id).await {
        Ok(Some(r)) => Ok(r),
        Ok(None) => Err(RtmpReceiverNotFound.into()),
        Err(e) => {
            eprintln!("SQL failure: {:?}", e);
            Err(SQLFailure.into())
        }
    }
}

/* Filters */
fn root(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path::end()
        .and(warp::get())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_root)
}

fn user_add(
    pool: Pool<Postgres>,
    prefix: String,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("user" / "add")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_auth_token())
        .and(warp::body::form().map(move |m: HashMap<String, String>| m.clone()))
        .and(with_redirect_uri(prefix))
        .and_then(render_user_add)
}

fn user_del(
    pool: Pool<Postgres>,
    prefix: String,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("user" / "delete")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_auth_token())
        .and(warp::body::form().map(move |m: HashMap<String, String>| m.clone()))
        .and(with_redirect_uri(prefix))
        .and_then(render_user_del)
}

fn user_status(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("user" / "status" / String)
        .and(warp::get())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_user_status)
}

fn rtmp_receiver_status(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("rtmp_receiver" / i64)
        .and(warp::get())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_rtmp_receiver_status)
}

fn rtmp_receiver_go_live(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("rtmp_receiver" / i64 / "go_live")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_rtmp_receiver_go_live)
}

fn rtmp_receiver_cut(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("rtmp_receiver" / i64 / "cut")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_rtmp_receiver_cut)
}

fn rtmp_receiver_subscribe(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("rtmp_receiver" / i64 / "subscribe")
        .and(warp::post())
        .and(with_pool(pool))
        .and(warp::body::form().map(move |m: HashMap<String, String>| m.clone()))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_rtmp_receiver_subscribe)
}

fn rtmp_receiver_unsubscribe(
    pool: Pool<Postgres>,
    prefix: String,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("rtmp_receiver" / i64 / "unsubscribe")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_tracker(clients))
        .and(with_auth_token())
        .and_then(render_rtmp_receiver_unsubscribe)
}

fn obs_profile_main(
    pool: Pool<Postgres>,
    hostname: String,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    let rtmp_app = format!("rtmp://{}/{}/", hostname, APP);
    warp::path!("obs" / "profile" / "BatonPass_OBS_Profile.zip")
        .and(warp::get())
        .and(with_pool(pool))
        .and(with_auth_token())
        .and(warp::any().map(move || rtmp_app.clone()))
        .and_then(generate_obs_scenes_main)
}

fn twitch_authentication(
    pool: Pool<Postgres>,
    prefix: String,
    validation_redirect_uri: String,
    client_id: String,
    secret: String,
    primary_admin: String,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("twitch")
        .and(warp::get())
        .and(with_pool(pool))
        .and(with_redirect_uri(prefix))
        .and(with_redirect_uri(validation_redirect_uri))
        .and(warp::any().map(move || client_id.clone()))
        .and(warp::any().map(move || secret.clone()))
        .and(warp::any().map(move || primary_admin.clone()))
        .and(warp::query::<HashMap<String, String>>())
        .and_then(render_twitch_authentication)
}

fn on_publish(
    pool: Pool<Postgres>,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("publish")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_tracker(clients))
        .and(warp::body::form().map(move |m: HashMap<String, String>| m.clone()))
        .and_then(render_publish)
}

fn on_unpublish(
    pool: Pool<Postgres>,
    clients: stream::Tracker,
) -> impl Filter<Extract = impl warp::Reply, Error = Rejection> + Clone {
    warp::path!("unpublish")
        .and(warp::post())
        .and(with_pool(pool))
        .and(with_tracker(clients))
        .and(warp::body::form().map(move |m: HashMap<String, String>| m.clone()))
        .and_then(render_unpublish)
}

/* Renderers */
async fn render_root(
    pool: Pool<Postgres>,
    redirect_uri: String,
    clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let session = logged_in_session(&pool, &token).await?;
    let users = fetch_all_users(&pool).await?;
    let mut active: Vec<(db::User, stream::RtmpStatus)> = Vec::new();
    for user in users.into_iter() {
        let status = clients.rtmp_status(&user.id).await;
        active.push((user, status));
    }
    let rtmp_receivers = fetch_all_rtmp_receivers(&pool).await?;
    let mut receivers: Vec<(db::RtmpReceiver, bool)> = Vec::new();
    for receiver in rtmp_receivers.into_iter() {
        let status = clients.rtmp_receiver_live(&receiver.id).await;
        receivers.push((receiver, status));
    }

    Ok(html().body(views::root(
        &redirect_uri,
        &session.user,
        &active,
        &receivers,
    )))
}

async fn generate_obs_scenes_main(
    pool: Pool<Postgres>,
    token: Option<String>,
    rtmp_app: String,
) -> Result<impl warp::Reply, warp::Rejection> {
    let session = logged_in_session(&pool, &token).await?;
    let mut zip_blob = std::io::Cursor::new(Vec::new());
    let mut archive = ZipWriter::new(&mut zip_blob);
    let options = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);

    let _ = archive.start_file("BatonPass/service.json", options);
    let _ = archive.write(b"{\"type\":\"rtmp_custom\",\"settings\":{\"server\":\"");
    let _ = archive.write(rtmp_app.as_bytes());
    let _ = archive.write(b"\",\"use_auth\":false,\"bwtest\":false,\"key\":\"");
    let _ = archive.write(session.user.stream_key.as_bytes());
    let _ = archive.write(b"\"}}");

    let _ = archive.start_file("BatonPass/streamEncoder.json", options);
    let _ = archive.write(b"{\"bitrate\":3000}");

    let _ = archive.start_file("BatonPass/recordEncoder.json", options);
    let _ = archive.write(b"{}");

    let _ = archive.start_file("BatonPass/basic.ini", options);
    let _ = archive.write(&embed_file::embed_bytes!("../static/obs/basic.ini").into_owned());

    archive.finish().expect("Should make zip");

    Ok(zip(&"BatonPass_RTMP.zip".to_string()).body(zip_blob.into_inner()))
}

async fn render_user_add(
    pool: Pool<Postgres>,
    token: Option<String>,
    form: HashMap<String, String>,
    redirect_uri: String,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _ = logged_in_session(&pool, &token).await?;

    match form.get("user-handle") {
        Some(handle) => match db::User::create(&pool, &handle).await {
            Ok(_) => Ok(redirect(&redirect_uri).body("")),
            Err(e) => {
                eprintln!("SQL failure: {:?}", e);
                Err(SQLFailure.into())
            }
        },
        None => Ok(redirect(&redirect_uri).body("")),
    }
}

async fn render_user_del(
    pool: Pool<Postgres>,
    token: Option<String>,
    form: HashMap<String, String>,
    redirect_uri: String,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _ = logged_in_session(&pool, &token).await?;

    match form.get("user-id") {
        Some(id) => match id.parse::<i64>() {
            Ok(id) => match db::User::delete(&pool, id).await {
                Ok(()) => Ok(redirect(&redirect_uri).body("")),
                Err(e) => {
                    eprintln!("SQL failure: {:?}", e);
                    Err(SQLFailure.into())
                }
            },
            Err(_) => Ok(redirect(&redirect_uri).body("")),
        },
        None => Ok(redirect(&redirect_uri).body("")),
    }
}

async fn render_user_status(
    handle: String,
    pool: Pool<Postgres>,
    redirect_uri: String,
    clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let session = logged_in_session(&pool, &token).await?;
    let user = fetch_user(&pool, &handle).await?;
    let status = clients.rtmp_status(&user.id).await;

    // TODO: Focused layout
    Ok(html().body(views::user_status(
        &redirect_uri,
        &session.user,
        &user,
        &status,
    )))
}

async fn render_rtmp_receiver_status(
    id: i64,
    pool: Pool<Postgres>,
    redirect_uri: String,
    clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let session = logged_in_session(&pool, &token).await?;
    let rtmp_receiver = fetch_rtmp_receiver(&pool, &id).await?;
    let subscription = clients.rtmp_receiver_subscription(&id).await;
    let live = clients.rtmp_receiver_live(&id).await;

    let users = fetch_all_users(&pool).await?;
    let mut active: Vec<(db::User, stream::RtmpStatus)> = vec![];
    for user in users.into_iter() {
        let status = clients.rtmp_status(&user.id).await;
        active.push((user, status));
    }

    Ok(html().body(views::rtmp_receiver_status(
        &redirect_uri,
        &session.user,
        &subscription,
        &active,
        &rtmp_receiver,
        live,
    )))
}

async fn render_rtmp_receiver_go_live(
    id: i64,
    pool: Pool<Postgres>,
    redirect_uri: String,
    mut clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _session = logged_in_session(&pool, &token).await?;
    let rtmp_receiver = fetch_rtmp_receiver(&pool, &id).await?;
    clients.start_broadcast(&rtmp_receiver).await;

    // TODO: Focused layout
    Ok(redirect(format!("{}/rtmp_receiver/{}", &redirect_uri, &id).as_str()).body(""))
}

async fn render_rtmp_receiver_cut(
    id: i64,
    pool: Pool<Postgres>,
    redirect_uri: String,
    mut clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _session = logged_in_session(&pool, &token).await?;
    let rtmp_receiver = fetch_rtmp_receiver(&pool, &id).await?;
    clients.cut_broadcast(&rtmp_receiver).await;

    // TODO: Focused layout
    Ok(redirect(format!("{}/rtmp_receiver/{}", &redirect_uri, &id).as_str()).body(""))
}

async fn render_rtmp_receiver_subscribe(
    id: i64,
    pool: Pool<Postgres>,
    form: HashMap<String, String>,
    redirect_uri: String,
    clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _session = logged_in_session(&pool, &token).await?;
    let return_page =
        redirect(format!("{}/rtmp_receiver/{}", &redirect_uri, &id).as_str()).body("");

    match form.get("user-id") {
        Some(uid) => match uid.parse::<i64>() {
            Ok(uid) => match db::User::by_id(&pool, uid).await {
                Ok(Some(user)) => {
                    let _rtmp_receiver = fetch_rtmp_receiver(&pool, &id).await?;
                    clients.rtmp_receiver_subscribe(&id, user).await;
                    Ok(return_page)
                }
                Ok(None) => {
                    // UserNotFound error here
                    Ok(return_page)
                }
                Err(e) => {
                    eprintln!("SQL failure: {:?}", e);
                    Err(SQLFailure.into())
                }
            },
            Err(_) => Ok(return_page),
        },
        None => Ok(return_page),
    }
}

async fn render_rtmp_receiver_unsubscribe(
    id: i64,
    pool: Pool<Postgres>,
    redirect_uri: String,
    clients: stream::Tracker,
    token: Option<String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let _session = logged_in_session(&pool, &token).await?;
    clients.rtmp_receiver_unsubscribe(&id).await;

    Ok(redirect(format!("{}/rtmp_receiver/{}", &redirect_uri, &id).as_str()).body(""))
}

async fn render_twitch_authentication(
    pool: Pool<Postgres>,
    redirect_uri: String,
    validation_redirect_uri: String,
    client_id: String,
    secret: String,
    primary_admin: String,
    query: HashMap<String, String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    match query.get("code") {
        Some(code) => {
            let handle = twitch::validate_user_token(
                client_id.as_str(),
                secret.as_str(),
                code.as_str(),
                validation_redirect_uri.as_str(),
            )
            .await?;
            let user = fetch_authorized_user(&pool, primary_admin.to_string(), handle).await?;
            match db::Session::create(&pool, &user).await {
                Ok(session) => {
                    Ok(set_token(session.token, redirect_uri).body("Success!  Redirecting"))
                }
                Err(e) => {
                    eprintln!("SQL failure: {:?}", e);
                    Err(SQLFailure.into())
                }
            }
        }
        None => Ok(redirect("https://twitch.tv/").body("")),
    }
}

async fn render_publish(
    pool: Pool<Postgres>,
    mut clients: stream::Tracker,
    message: HashMap<String, String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    eprintln!("{:?}", message);

    let app = match message.get("app") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };
    let name = match message.get("name") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };
    let call = match message.get("call") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };

    if call == "publish" && app == APP {
        match db::User::by_stream_key(&pool, name).await {
            Ok(Some(u)) => {
                eprint!("User {} started stream", u.handle);
                clients.publish(&u.id).await;
                Ok(html().body(""))
            }
            Ok(None) => Err(PublishNotAuthorized.into()),
            Err(e) => {
                eprintln!("SQL failure: {:?}", e);
                Err(SQLFailure.into())
            }
        }
    } else {
        Err(PublishNotAuthorized.into())
    }
}

async fn render_unpublish(
    pool: Pool<Postgres>,
    mut clients: stream::Tracker,
    message: HashMap<String, String>,
) -> Result<impl warp::Reply, warp::Rejection> {
    eprintln!("{:?}", message);

    let app = match message.get("app") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };
    let name = match message.get("name") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };
    let call = match message.get("call") {
        None => return Err(PublishNotAuthorized.into()),
        Some(s) => s,
    };

    // TODO: set app
    if call == "publish_done" && app == APP {
        match db::User::by_stream_key(&pool, name).await {
            Ok(Some(u)) => {
                eprint!("User {} ended stream", u.handle);
                clients.unpublish(&u.id).await;
                Ok(html().body(""))
            }
            Ok(None) => Err(PublishNotAuthorized.into()),
            Err(e) => {
                eprintln!("SQL failure: {:?}", e);
                Err(SQLFailure.into())
            }
        }
    } else {
        Err(PublishNotAuthorized.into())
    }
}
