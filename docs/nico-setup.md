# Niconico live

The app monitors Niconico live (ニコ生) channels like Twitch and Kick
channels. It records a program while it runs and restreams it to the
channel's output mode.

## How detection works

Two paths watch for a live start:

- **Push.** The app holds a WebPush subscription for one Nico account.
  Nico sends a push when a broadcaster the account follows starts a
  program. The app resolves the program to its broadcaster and starts
  at once.
- **Poll.** Each monitoring interval, the app reads the watch page of
  every monitored channel. A page that fails to read counts as
  offline, so a broken page stops a recording instead of holding it.
  A program channel (below) polls its program page the same way.
  Push does not cover it: a push names a broadcaster, not a program
  channel.

The stream itself comes from the built-in streamlink nicolive plugin.
The plugin logs in with the account session and holds a viewing seat
while it streams.

## Set up

1. Pick the Nico account. The account watches the streams, so it needs
   the right to view every program you monitor.
2. Push fires only for followed broadcasters. A channel you add with
   `/add` follows its broadcaster for you, with the session account.
   A channel you add through the config file or the web panel does
   not: follow those broadcasters by hand. The poll covers the rest,
   so a missed follow costs speed, not the recording.
3. Turn on browser push notifications in the account settings. Without
   them, Nico sends no push to the account.
4. Get the account session. In your browser, open the cookies for
   `nicovideo.jp` and copy the value of `user_session`. Treat the
   value like a password: it logs in as the account.
5. Put the value in the env file as `NICO_USER_SESSION`, and set the
   config:

   ```json
   "nico": {
       "enabled": true,
       "user_session": "${NICO_USER_SESSION}",
       "email": "${NICO_EMAIL}",
       "password": "${NICO_PASSWORD}",
       "push_state_file": "nico_push.json",
       "session_state_file": "nico_session.json"
   }
   ```

   The `email` and `password` keys are optional. They only serve
   the re-login on session expiry below, so you can leave them out
   and refresh `user_session` by hand instead. If you set them, put
   the account email and password in the env file as `NICO_EMAIL`
   and `NICO_PASSWORD`.

6. Add channels as `nico:<user id>` or `nico:co<community id>`, with
   `/add`, the web panel, or the config file. The user id is the number
   in the user page URL (`https://www.nicovideo.jp/user/<id>`).
   `/remove` stops the monitoring but never unfollows: the follow
   stays on the account until you remove it there. A community that
   needs owner approval to join cannot be followed this way; the app
   logs it and the poll covers the channel.

   One program alone also works: add `nico:lv<program id>` or the
   program URL (`https://live.nicovideo.jp/watch/lv<program id>`).
   Add it before the program starts. The app records the program when
   it starts, and it removes the channel when the program ends. The
   removal also drops the channel's per-channel settings, and the
   admin gets one notice. A program channel has no broadcaster to
   follow, so push never covers it: the poll alone watches it.

   With a Telegram destination, the channel photo comes from the
   Nico image: the user avatar for a user channel, and the program
   thumbnail for a program channel. A community channel gets no
   photo, and a default blank avatar counts as no image.

The push listener stores its subscription in `push_state_file`, next
to `config.json`. The file holds the push private key, so the app
writes it with mode 0600. Back it up with the data directory. A lost
file is not fatal: the app registers a new subscription on the next
start.

## Session expiry

A `user_session` dies over time, and Nico gives no warning. The app
notices when a call reads as an auth failure: the push registration
or a follow answers with status 401 or 403.

With `email` and `password` set, the app then logs in once, with
the same login the streamlink plugin uses, and retries the failed
call with the fresh session. The fresh session goes to
`session_state_file`, next to `config.json`, with mode 0600. A
restart reads it back, and it wins over the `user_session` in the
config. One login runs at most once per hour, and the wait survives
restarts, so a dead account cannot turn into a login storm.

With no credentials set, nothing logs in. The app logs the dead
session, and the admin gets one Telegram notice per failure
episode, like a failed re-login gets. Detection then runs without
an account until you set a fresh `user_session`: public programs
still record, member-only programs do not.

Two limits stay:

- **Two-factor accounts.** A login that asks for a one-time
  password cannot finish here. The app cannot answer that step, so
  the re-login fails and the notice goes out. Such accounts keep
  the manual `user_session` refresh.
- **Bot checks.** Nico can answer a server login with a bot check
  instead of a session. That login fails the same way, with the
  same notice.

## Limits

- **Unofficial.** Nico offers no public API for this. The push
  registration and the watch page data format can change without
  notice, and detection then breaks until the app adapts.
- **Entitlements.** Paid and member-only programs need an account that
  may watch them. The session account is that account.
- **Follows.** Push covers followed broadcasters only. `/add` keeps
  the account's follows in sync for the channels it adds, and
  `/remove` leaves the follow in place. Keep the rest in sync by
  hand, or rely on the poll for them.
- **Categories.** Nico pages give the app no category, and a category
  filter never matches a missing category. A Nico channel with a
  category filter therefore never records. Leave Nico channels without
  a filter.
