use reqwest::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName};
use serde::Deserialize;

const TOKEN_URI: &str = "https://id.twitch.tv/oauth2/token";
const USERINFO_URI: &str = "https://id.twitch.tv/oauth2/userinfo";
const LOOKUP_LOGIN_URI: &str = "https://api.twitch.tv/helix/users";

#[derive(Debug)]
pub struct Unreachable;
#[derive(Debug)]
pub struct AuthFailed;
#[derive(Debug)]
pub struct IDLookupFailed;
#[derive(Debug)]
pub struct UsernameLookupFailed;

impl warp::reject::Reject for Unreachable {}
impl warp::reject::Reject for AuthFailed {}
impl warp::reject::Reject for IDLookupFailed {}
impl warp::reject::Reject for UsernameLookupFailed {}

#[derive(Deserialize, Debug)]
struct Token {
    access_token: String,
}

#[derive(Deserialize, Debug)]
struct ID {
    sub: String,
}

#[derive(Deserialize, Debug)]
struct UserInfos {
    data: Vec<UserInfo>,
}

#[derive(Deserialize, Debug)]
struct UserInfo {
    login: String,
}

pub async fn validate_user_token(
    client_id: &str,
    secret: &str,
    code: &str,
    redirect_uri: &str,
) -> Result<String, warp::Rejection> {
    let client = Client::new();
    let token = fetch_token(&client, client_id, secret, code, redirect_uri).await?;

    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
    headers.insert(AUTHORIZATION, format!("Bearer {}", token).parse().unwrap());
    headers.insert(
        HeaderName::from_lowercase(b"client-id").unwrap(),
        client_id.parse().unwrap(),
    );

    let id = fetch_user_id(&client, &headers).await?;
    let login = fetch_user_login(&client, &headers, id).await?;
    Ok(login)
}

async fn fetch_token(
    client: &Client,
    client_id: &str,
    secret: &str,
    code: &str,
    redirect_uri: &str,
) -> Result<String, warp::Rejection> {
    let params = [
        ("client_id", client_id),
        ("client_secret", secret),
        ("code", code),
        ("grant_type", "authorization_code"),
        ("redirect_uri", redirect_uri),
    ];
    match client.post(TOKEN_URI).form(&params).send().await {
        Ok(response) => match response.json::<Token>().await {
            Err(_) => Err(AuthFailed.into()),
            Ok(token) => Ok(token.access_token),
        },
        Err(_) => Err(Unreachable.into()),
    }
}

async fn fetch_user_id(client: &Client, headers: &HeaderMap) -> Result<u64, warp::Rejection> {
    match client
        .get(USERINFO_URI)
        .headers(headers.clone())
        .send()
        .await
    {
        Ok(response) => match response.json::<ID>().await {
            Err(_) => Err(IDLookupFailed.into()),
            Ok(uid) => match uid.sub.parse() {
                Ok(id) => Ok(id),
                Err(_) => Err(IDLookupFailed.into()),
            },
        },
        Err(_) => Err(Unreachable.into()),
    }
}

async fn fetch_user_login(
    client: &Client,
    headers: &HeaderMap,
    uid: u64,
) -> Result<String, warp::Rejection> {
    match client
        .get(LOOKUP_LOGIN_URI)
        .headers(headers.clone())
        .query(&[("id", uid)])
        .send()
        .await
    {
        Ok(response) => match response.json::<UserInfos>().await {
            Err(s) => {
                dbg!(s);
                Err(UsernameLookupFailed.into())
            }
            Ok(logins) => Ok(logins.data[0].login.clone()),
        },
        Err(_) => Err(Unreachable.into()),
    }
}
