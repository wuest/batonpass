use rand::{RngExt, distr::Alphanumeric};
use std::collections::HashMap;
use std::fs;
use std::fs::Permissions;
use std::os::unix::fs::{PermissionsExt, mkfifo};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::process::Command;
use tokio::sync::broadcast::{Receiver, Sender, channel};
use tokio::time::{Duration, sleep};

use crate::db;

/* Hey there code reviewer
 * There are many sins in here.  I am sorry but not repentant.
 * This will be cleaned up after open sourcing, but for now I am exhaustively
 * (exhaustedly) manually testing everything.
 *
 * You'll notice some duplication.  Sorry about that.  I've tried to remember to mark areas where
 * I've copied stuff around with TODOs.
 */

// TODO: configure value of APP
const APP: &str = "batonpass";

fn generate_tmp_filename() -> String {
    const NAME_LENGTH: usize = 40;
    let mut rng = rand::rng();
    let mut unsolved = true;
    let mut filepath: String = "".to_string();

    while unsolved {
        let filename = (0..NAME_LENGTH)
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect::<String>();

        filepath = format!("/tmp/{}", filename).to_string();
        unsolved = fs::exists(Path::new(&filepath)).expect("Must have access to /tmp");
    }
    filepath
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub enum RtmpStatus {
    Inactive,
    Active,
    Live,
}

#[derive(Debug)]
struct UserInfo {
    rtmp_status: RtmpStatus,
}

impl Default for UserInfo {
    fn default() -> Self {
        Self {
            rtmp_status: RtmpStatus::Inactive,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum BroadcastSource {
    OfflineVideo,
    RtmpFeed,
}

#[derive(Clone, Debug)]
struct BroadcastInfo {
    cut_channel: Sender<()>,
    subscription_cut_channel: Sender<()>,
    broadcast_source: BroadcastSource,
    fifo_path: String,
}

#[derive(Debug)]
struct InnerTracker {
    // This is where it's used so let's keep it here
    offline_video_path: String,
    // User ID -> UserInfo
    users: HashMap<i64, UserInfo>,
    // RtmpReceiver ID -> BroadcastInfo
    broadcasts: HashMap<i64, BroadcastInfo>,
    // RtmpReceiver ID -> User, manages top-level subscriptions
    subscriptions: HashMap<i64, db::User>,
}

#[derive(Debug)]
pub struct Tracker {
    inner: Arc<Mutex<InnerTracker>>,
}

impl Clone for Tracker {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Tracker {
    pub fn new(offline_video_path: String) -> Self {
        Self {
            inner: Arc::new(Mutex::new(InnerTracker {
                offline_video_path: offline_video_path,
                users: HashMap::new(),
                broadcasts: HashMap::new(),
                subscriptions: HashMap::new(),
            })),
        }
    }

    pub async fn rtmp_status(&self, id: &i64) -> RtmpStatus {
        let inner = self.inner.lock().unwrap();
        let users = &inner.users;
        match users.get(id) {
            Some(user) => user.rtmp_status.clone(),
            None => RtmpStatus::Inactive,
        }
    }

    pub async fn rtmp_receiver_live(&self, id: &i64) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.broadcasts.contains_key(id)
    }

    pub async fn rtmp_receiver_subscription(&self, id: &i64) -> Option<db::User> {
        let inner = self.inner.lock().unwrap();
        inner.subscriptions.get(id).cloned()
    }

    pub async fn rtmp_receiver_subscribe(&self, id: &i64, user: db::User) {
        let mut inner = self.inner.lock().unwrap();
        match inner.broadcasts.remove(id) {
            // Just setting up for an upcoming stream
            None => (),
            // The broadcast is live, so we're going to need to take some sort of action...
            Some(broadcast) => {
                match inner.users.get(&user.id).map(|u| u.rtmp_status.clone()) {
                    // ...but the user isn't, so we're playing the offline video
                    None | Some(RtmpStatus::Inactive) => {
                        if broadcast.broadcast_source == BroadcastSource::RtmpFeed {
                            let (subscription_tx, subscription_rx) = channel::<()>(1);
                            let path = broadcast.fifo_path.clone();
                            let offline_video_path = inner.offline_video_path.clone();

                            let _ = broadcast.subscription_cut_channel.send(());
                            let _ = tokio::spawn(async move {
                                broadcast_redirect(subscription_rx, offline_video_path, path, true)
                                    .await
                            });

                            inner.broadcasts.insert(
                                *id,
                                BroadcastInfo {
                                    cut_channel: broadcast.cut_channel,
                                    subscription_cut_channel: subscription_tx,
                                    broadcast_source: BroadcastSource::OfflineVideo,
                                    fifo_path: broadcast.fifo_path,
                                },
                            );
                        } else {
                            inner.broadcasts.insert(*id, broadcast);
                        }
                    }
                    // ...and so is the user!  Let's get this party started
                    Some(_) => {
                        /* DUPLICATED */
                        // TODO port etc
                        let app = format!("rtmp://localhost:1935/{}/{}", APP, user.stream_key);

                        let (subscription_tx, subscription_rx) = channel::<()>(1);
                        let path = broadcast.fifo_path.clone();
                        let _ = broadcast.subscription_cut_channel.send(());

                        let _ = tokio::spawn(async move {
                            broadcast_redirect(subscription_rx, app, path, false).await
                        });

                        inner.broadcasts.insert(
                            *id,
                            BroadcastInfo {
                                cut_channel: broadcast.cut_channel,
                                subscription_cut_channel: subscription_tx,
                                broadcast_source: BroadcastSource::RtmpFeed,
                                fifo_path: broadcast.fifo_path,
                            },
                        );
                        /* TODO DUPLICATED */
                    }
                }
            }
        }
        inner.subscriptions.insert(*id, user);
    }

    pub async fn rtmp_receiver_unsubscribe(&self, id: &i64) {
        let mut inner = self.inner.lock().unwrap();
        match inner.broadcasts.remove(id) {
            None => (),
            Some(broadcast) => {
                /* DUPLICATED */
                if broadcast.broadcast_source == BroadcastSource::RtmpFeed {
                    let (subscription_tx, subscription_rx) = channel::<()>(1);
                    let path = broadcast.fifo_path.clone();
                    let offline_video_path = inner.offline_video_path.clone();

                    let _ = broadcast.subscription_cut_channel.send(());
                    let _ = tokio::spawn(async move {
                        broadcast_redirect(subscription_rx, offline_video_path, path, true).await
                    });

                    inner.broadcasts.insert(
                        *id,
                        BroadcastInfo {
                            cut_channel: broadcast.cut_channel,
                            subscription_cut_channel: subscription_tx,
                            broadcast_source: BroadcastSource::OfflineVideo,
                            fifo_path: broadcast.fifo_path,
                        },
                    );
                } else {
                    inner.broadcasts.insert(*id, broadcast);
                };

                /* TODO DUPLICATED */
            }
        };
        inner.subscriptions.remove(id);
    }

    pub async fn publish(&mut self, id: &i64) {
        let mut inner = self.inner.lock().unwrap();
        match inner.users.get_mut(id) {
            None => {
                let mut user = UserInfo::default();
                user.rtmp_status = RtmpStatus::Active;

                inner.users.insert(*id, user);
            }
            Some(user) => {
                (*user).rtmp_status = RtmpStatus::Active;
            }
        }

        for (sub_id, user) in inner.subscriptions.clone().iter() {
            if user.id == *id {
                match inner.broadcasts.remove(sub_id) {
                    None => {}
                    Some(broadcast) => {
                        /* DUPLICATED */
                        // TODO port etc
                        let app = format!("rtmp://localhost:1935/{}/{}", APP, user.stream_key);
                        let (subscription_tx, subscription_rx) = channel::<()>(1);
                        let path = broadcast.fifo_path.clone();
                        let _ = broadcast.subscription_cut_channel.send(());

                        let _ = tokio::spawn(async move {
                            broadcast_redirect(subscription_rx, app, path, false).await
                        });

                        inner.broadcasts.insert(
                            *sub_id,
                            BroadcastInfo {
                                cut_channel: broadcast.cut_channel,
                                subscription_cut_channel: subscription_tx,
                                broadcast_source: BroadcastSource::RtmpFeed,
                                fifo_path: broadcast.fifo_path,
                            },
                        );
                    }
                }
            }
        }
    }

    pub async fn unpublish(&mut self, id: &i64) {
        let mut inner = self.inner.lock().unwrap();
        match inner.users.remove(id) {
            None => {}
            Some(_user) => {
                // Top level subscriptions
                for (sub_id, sub_user) in inner.subscriptions.clone().iter() {
                    if *id == sub_user.id {
                        match inner.broadcasts.remove(sub_id) {
                            None => {}
                            Some(broadcast) => {
                                let offline_video_path = inner.offline_video_path.clone();
                                let path = broadcast.fifo_path.clone();
                                let (subscription_tx, subscription_rx) = channel::<()>(1);
                                let _ = broadcast.subscription_cut_channel.send(());
                                let _ = tokio::spawn(async move {
                                    broadcast_redirect(
                                        subscription_rx,
                                        offline_video_path,
                                        path,
                                        true,
                                    )
                                    .await
                                });

                                inner.broadcasts.insert(
                                    *sub_id,
                                    BroadcastInfo {
                                        cut_channel: broadcast.cut_channel,
                                        subscription_cut_channel: subscription_tx,
                                        broadcast_source: BroadcastSource::OfflineVideo,
                                        fifo_path: broadcast.fifo_path,
                                    },
                                );
                            }
                        }
                    }
                }
                // TODO: Multi-user subscriptions
            }
        }
    }

    pub async fn rtmp_receiver_status(&self, id: &i64) -> RtmpStatus {
        let inner = self.inner.lock().unwrap();
        let users = &inner.users;
        match users.get(id) {
            Some(user) => user.rtmp_status.clone(),
            None => RtmpStatus::Inactive,
        }
    }

    pub async fn start_broadcast(&mut self, target: &db::RtmpReceiver) {
        //TODO: This should be twitch
        //
        //let app = format!("rtmp://localhost:1935/ap/{}", &target.twitch_key);
        //let app = format!("rtmp://iad05.contribute.live-video.net/app/{}", &target.twitch_key);
        let app = format!(
            "rtmp://use10.contribute.live-video.net/app/{}",
            &target.twitch_key
        );

        let mut inner = self.inner.lock().unwrap();
        if inner.broadcasts.contains_key(&target.id) {
            return;
        }

        /* DUPLICATED */
        let broadcast_fifo_path = generate_tmp_filename();
        let _ = mkfifo(
            Path::new(&broadcast_fifo_path),
            Permissions::from_mode(0o600),
        )
        .expect("Must be able to make fifo");

        let (broadcast_tx, broadcast_rx) = channel::<()>(1);
        let path = broadcast_fifo_path.clone();
        let rtmp_app = app.clone();
        let _broadcast_thread =
            tokio::spawn(async move { broadcast_ffmpeg(broadcast_rx, rtmp_app, path).await });

        // This is a live broadcast, so either hook in a waiting live rtmp feed or the offline video
        let (subscription_tx, subscription_rx) = channel::<()>(1);
        let path = broadcast_fifo_path.clone();
        match inner.subscriptions.get(&target.id) {
            // No existing subscription, can simply launch the offline video
            None => {
                dbg!("a");
                let offline_video_path = inner.offline_video_path.clone();
                let _ = tokio::spawn(async move {
                    broadcast_redirect(subscription_rx, offline_video_path, path, true).await
                });

                inner.broadcasts.insert(
                    target.id,
                    BroadcastInfo {
                        cut_channel: broadcast_tx,
                        subscription_cut_channel: subscription_tx,
                        broadcast_source: BroadcastSource::OfflineVideo,
                        fifo_path: broadcast_fifo_path.clone(),
                    },
                );
            }
            // A subscription exists, go live if the user is live, launch offline video otherwise
            Some(user) => {
                dbg!("b");
                let users = &inner.users;
                match users.get(&user.id).map(|u| u.rtmp_status.clone()) {
                    Some(RtmpStatus::Active) | Some(RtmpStatus::Live) => {
                        dbg!("c");
                        let rtmp_source =
                            format!("rtmp://localhost:1935/{}/{}", APP, user.stream_key);
                        let _ = tokio::spawn(async move {
                            broadcast_redirect(subscription_rx, rtmp_source, path, false).await
                        });

                        inner.broadcasts.insert(
                            target.id,
                            BroadcastInfo {
                                cut_channel: broadcast_tx,
                                subscription_cut_channel: subscription_tx,
                                broadcast_source: BroadcastSource::RtmpFeed,
                                fifo_path: broadcast_fifo_path,
                            },
                        );
                    }
                    Some(RtmpStatus::Inactive) | None => {
                        dbg!("d");
                        let offline_video_path = inner.offline_video_path.clone();
                        let _ = tokio::spawn(async move {
                            broadcast_redirect(subscription_rx, offline_video_path, path, true)
                                .await
                        });

                        inner.broadcasts.insert(
                            target.id,
                            BroadcastInfo {
                                cut_channel: broadcast_tx,
                                subscription_cut_channel: subscription_tx,
                                broadcast_source: BroadcastSource::OfflineVideo,
                                fifo_path: broadcast_fifo_path.clone(),
                            },
                        );
                    }
                };
            }
        }
        /* TODO DUPLICATED */
    }

    pub async fn cut_broadcast(&mut self, target: &db::RtmpReceiver) {
        let mut inner = self.inner.lock().unwrap();
        match inner.broadcasts.remove(&target.id) {
            None => (),
            Some(broadcast) => {
                let _ = broadcast.cut_channel.send(());
                let _ = broadcast.subscription_cut_channel.send(());
            }
        }
    }
}

#[rustfmt::skip]
async fn broadcast_ffmpeg(mut shutdown: Receiver<()>, app: String, broadcast_fifo_path: String) {
    let mut command = Command::new("ffmpeg");
    let command = ffmpeg_broadcast_command(&mut command, app, broadcast_fifo_path);
    let mut ffmpeg = command
        .spawn()
        .expect("Could not spawn ffmpeg");

    loop {
        tokio::select! {
            _ = ffmpeg.wait() => {
                ffmpeg = command
                    .spawn()
                    .expect("Could not respawn ffmpeg");
            },
            _ = (shutdown.recv()) => break,
        }
    }
    drop(ffmpeg);
}

async fn broadcast_redirect(
    mut shutdown: Receiver<()>,
    source: String,
    broadcast_fifo_path: String,
    offline_video: bool,
) {
    let pipe = loop {
        match tokio::net::unix::pipe::OpenOptions::new().open_sender(&broadcast_fifo_path) {
            Ok(tx) => break tx,
            _ => {}
        }

        sleep(Duration::from_millis(50)).await;
    };

    let mut command = Command::new("ffmpeg");
    let command = if offline_video {
        ffmpeg_offline_video_command(&mut command, source)
    } else {
        ffmpeg_redirect_command(&mut command, source)
    };

    let fd = pipe.into_nonblocking_fd().expect("Cannot change pipe mode");

    let mut ffmpeg = command.stdout(fd).spawn().expect("Could not spawn ffmpeg");

    loop {
        tokio::select! {
            _ = ffmpeg.wait() => {
                dbg!("relaunching");
                let pipe = loop {
                    match tokio::net::unix::pipe::OpenOptions::new().open_sender(&broadcast_fifo_path) {
                        Ok(tx) => break tx,
                        _ => {},
                    }

                    sleep(Duration::from_millis(50)).await;
                };
                let fd = pipe.into_nonblocking_fd().expect("Cannot change pipe mode");
                ffmpeg = command
                    .stdout(fd)
                    .spawn()
                    .expect("Could not relaunch ffmpeg");
            },
            _ = (shutdown.recv()) => break,
        }
    }
}

// Args are mostly paired up, so rustfmt shouldn't muck with this
#[rustfmt::skip]
fn ffmpeg_broadcast_command<'a>(
    cmd: &'a mut Command,
    app: String,
    broadcast_fifo_path: String,
) -> &'a mut Command {
    cmd.arg("-loglevel").arg("warning")
        .arg("-i").arg(broadcast_fifo_path)
        .arg("-c").arg("copy")
        .arg("-b:v").arg("3000k")
        .arg("-maxrate").arg("3000k")
        .arg("-bufsize").arg("3000k")
        .arg("-acodec").arg("aac")
        .arg("-preset").arg("medium")
        .arg("-f").arg("flv")
        .arg("-rtmp_live").arg("live")
        .arg(app)
        .kill_on_drop(true)
}

#[rustfmt::skip]
fn ffmpeg_redirect_command<'a>(cmd: &'a mut Command, source: String) -> &'a mut Command {
    cmd.arg("-loglevel").arg("warning")
        .arg("-i").arg(source)
        .arg("-c:v").arg("copy")
        .arg("-c:a").arg("aac")
        .arg("-f").arg("mpegts")
        .arg("pipe:1")
        .kill_on_drop(true)
}

#[rustfmt::skip]
fn ffmpeg_offline_video_command<'a>(cmd: &'a mut Command, source: String) -> &'a mut Command {
    cmd.arg("-loglevel").arg("warning")
        .arg("-stream_loop").arg("-1")
        .arg("-re")
        .arg("-i").arg(source)
        .arg("-c").arg("copy")
        .arg("-f").arg("mpegts")
        .arg("pipe:1")
        .kill_on_drop(true)
}
