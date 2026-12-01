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

The stream itself comes from the built-in streamlink nicolive plugin.
The plugin logs in with the account session and holds a viewing seat
while it streams.

## Set up

1. Pick the Nico account. The account watches the streams, so it needs
   the right to view every program you monitor.
2. Follow each broadcaster you monitor. Push fires only for followed
   broadcasters. The poll covers the rest, so a missed follow costs
   speed, not the recording.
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
       "push_state_file": "nico_push.json"
   }
   ```

6. Add channels as `nico:<user id>` or `nico:co<community id>`, with
   `/add`, the web panel, or the config file. The user id is the number
   in the user page URL (`https://www.nicovideo.jp/user/<id>`). A
   program URL (`lv...`) names one program, not a channel, so the app
   rejects it as a channel.

The push listener stores its subscription in `push_state_file`, next
to `config.json`. The file holds the push private key, so the app
writes it with mode 0600. Back it up with the data directory. A lost
file is not fatal: the app registers a new subscription on the next
start.

## Limits

- **Unofficial.** Nico offers no public API for this. The push
  registration and the watch page data format can change without
  notice, and detection then breaks until the app adapts.
- **Entitlements.** Paid and member-only programs need an account that
  may watch them. The session account is that account.
- **Follows.** Push covers followed broadcasters only. Keep the
  account's follows in sync with the monitored list, or rely on the
  poll for the rest.
- **Categories.** Nico pages give the app no category, and a category
  filter never matches a missing category. A Nico channel with a
  category filter therefore never records. Leave Nico channels without
  a filter.
