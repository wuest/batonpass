use askama::Template;

use crate::db;
use crate::stream;

#[derive(Template)]
#[template(path = "root.html")]
struct Root<'a> {
    prefix: &'a String,
    user: &'a db::User,
    users: &'a Vec<(db::User, stream::RtmpStatus)>,
    rtmp_receivers: &'a Vec<(db::RtmpReceiver, bool)>,
}

pub fn root(
    prefix: &String,
    user: &db::User,
    users: &Vec<(db::User, stream::RtmpStatus)>,
    rtmp_receivers: &Vec<(db::RtmpReceiver, bool)>,
) -> String {
    Root {
        prefix: prefix,
        user: user,
        users: users,
        rtmp_receivers: rtmp_receivers,
    }
    .render()
    .unwrap()
}

#[derive(Template)]
#[template(path = "user_status.html")]
struct UserStatus<'a> {
    prefix: &'a String,
    user: &'a db::User,
    focused_user: &'a db::User,
    focused_status: stream::RtmpStatus,
}

pub fn user_status(
    prefix: &String,
    user: &db::User,
    focused_user: &db::User,
    focused_status: &stream::RtmpStatus,
) -> String {
    UserStatus {
        prefix: prefix,
        user: user,
        focused_user: focused_user,
        focused_status: focused_status.clone(),
    }
    .render()
    .unwrap()
}

#[derive(Template)]
#[template(path = "rtmp_receiver_status.html")]
struct RtmpReceiverStatus<'a> {
    prefix: &'a String,
    user: &'a db::User,
    subscription: Option<db::User>,
    users: &'a Vec<(db::User, stream::RtmpStatus)>,
    rtmp_receiver: &'a db::RtmpReceiver,
    live: bool,
}

pub fn rtmp_receiver_status(
    prefix: &String,
    user: &db::User,
    subscription: &Option<db::User>,
    users: &Vec<(db::User, stream::RtmpStatus)>,
    rtmp_receiver: &db::RtmpReceiver,
    live: bool,
) -> String {
    RtmpReceiverStatus {
        prefix: prefix,
        user: user,
        subscription: subscription.clone(),
        users: users,
        rtmp_receiver: rtmp_receiver,
        live: live,
    }
    .render()
    .unwrap()
}
