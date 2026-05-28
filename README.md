# BatonPass: stream marathon toolkit

BatonPass provides tooling for managing incoming RTMP feeds (via e.g. nginx's
rtmp module) and streaming to a target RTMP application, with a particular focus
on Twitch streaming.  This is primarily intended as tooling for the smooth
operation of multi-remote-participant charity marathons.

## Setup and Usage

As of v0.0.1 there is relatively little setup required.  The server requires
that ffmpeg be local to the machine and that a postgres database be reachable.
An RTMP application should be configured to use the authenticate via
BatonPass, notify BatonPass of client disconnections, and have playback
available to the application.  A minimal application configuration may look
similar to:

```nginx
application batonpass {
  live on;
  record off;

  on_publish http://127.0.0.1:3030/publish;
  on_publish_done http://127.0.0.1:3030/unpublish;
}
```

The default behavior is to look for configuration at
`/etc/batonpass/server.toml`, though the `-c` commandline argument can override
this behavior.  There is a default configuration file located at
[default_config][static/default_config.toml].

Note that the default configuration expects an MP4 file to be located at
`/etc/batonpass/commercial_break.mp4`.  This file is played whenever a given
RTMP target is designated live and does not have an RTMP stream directed
towards it.

### Twitch OAuth

At present all user authentication is solely achieved via Twitch OAuth.  As
such, you will want to set up a [twitch_app][Twitch app] to handle this.

### User Configuration

The user indicated as the `primary_admin` in the configuration will initially
be the only user which can log on.  Any user marked as an admin[^1] can add
new users who may authenticate.  Any username added is assumed to match a
Twitch username.

### Stream Target Configuration

Stream targets (external RTMP applications which should be streamed to,
currently limited to Twitch) are currently added via SQL to the
`rtmp_receivers` table directly.  The `display_name` will be displayed in the
dashboard, and `twitch_key` is the stream key to which to stream, generally
starting with `live_`.

Once an RTMP Receiver is configured, clicking **Go Live** in the Receiver page
in the dashboard will begin streaming to the Twitch channel.  Any time a user
is not live and set to stream to the RTMP Receiver, the default
`commercial_break.mp4` configured in `server.toml` will be played in a loop.

## This Is Not A Place of Honor

The state of v0.0.1 is the result of a time crunch leading up to an event, and
there's a BUNCH of cut corners at the moment.  This was sufficient to run an
event, but it's far from a satisfying piece of software at the moment.

Expect major changes as this suite is developed out.

## Acknowledgements

This project includes icons adapted from IBM's Carbon Design System under the
terms of the [carbon-license][Apache 2.0 License].  Adaptations are limited
to minor structural changes to the SVG data and recoloring.

## License

Licensed under the Apache License, Version 2.0.  The full text of the license
can be obtained at http://www.apache.org/licenses/LICENSE-2.0.

[^1]: This is currently only achieved via SQL.

[default_config]: blob/main/static/default_config.toml
[twitch_app]: https://dev.twitch.tv/docs/authentication/register-app
[carbon-license]: https://github.com/carbon-design-system/carbon-icons/blob/e2c99f6a2f6978fe83bb804ca28b695c510742df/LICENSE.md
