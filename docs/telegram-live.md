# Telegram live restream

The app can send a live stream to a Telegram channel. The modes are:

- `telegram`: Telegram only. Telegram keeps no archive, so nothing stays after the stream ends.
- `telegram_both`: Telegram plus a disk file. The disk file is the archive.

Set the mode per channel with `channel_output_modes`, or for all channels with `output_mode`.

## Why a user account

Bots cannot start a Telegram live stream. The MTProto calls for a channel, a live stream, and its RTMP address are user-only. So this feature logs in a Telegram **user account**, not the bot.

The account must own or manage each target channel. One Telegram channel can hold one live stream at a time. Two sources that are live at once need two Telegram channels.

## Setup

1. Open https://my.telegram.org/apps and create an app. Note the api id and the api hash.
2. Set them in `config.json`. Use env placeholders for the secrets:

   ```json
   "telegram_live": {
       "enabled": true,
       "api_id": "${TELEGRAM_API_ID}",
       "api_hash": "${TELEGRAM_API_HASH}",
       "session": "telegram_live.session",
       "auto_create_channels": true,
       "record": false,
       "title_timestamp": true,
       "post_chat_log": true,
       "forward_recording": true,
       "audio_mode": "copy"
   }
   ```

3. Log the account in, in an interactive terminal:

   ```sh
   stream-archive-setup-telegram-live
   ```

   Telethon asks for the phone number, the login code, and the two-step password when the account has one. The session file holds the login after that. Keep the file private: it is a full login for that account.
4. Restart the app and set a channel to `telegram` or `telegram_both`.

## Target channels

`channel_telegram_peers` maps a monitored channel to a Telegram channel peer id (marked, `-100...`):

```json
"channel_telegram_peers": {"twitch:example": -1001234567890}
```

With `telegram_live.auto_create_channels` on (the default), a channel with no entry gets a new **private** Telegram channel at its first stream. The app stores the peer id in `config.json` at once, so a restart reuses the same channel. The channel title is `<name> restream`, and its description links the source.

## Channel photo, stream title, chat log

At each stream start the app sets the Telegram channel photo to the broadcaster's profile image (Twitch `profile_image_url`, Kick `profile_picture`). The applied URL is stored in `channel_telegram_icon_urls`, so the photo is set once and again only when the broadcaster changes their icon. This also covers channels that exist already: the photo lands at their next stream. Icons are best effort: a failed lookup, download, or set never blocks the stream.

The live stream title is `author - title`, plus the start time in the app timezone when `telegram_live.title_timestamp` is on (the default): `author - title (2026-11-24 12:31 JST)`.

When a Telegram restream ends and `telegram_live.post_chat_log` is on (the default), the finished chat log file is posted to the channel. This needs `record_chat`: without a chat file there is nothing to post.

With `telegram_live.record` on, the server-side recording lands in the account's Saved Messages after the stream ends. Saved Messages has no shareable link, so with `telegram_live.forward_recording` on (the default) the app forwards the file to the channel once it arrives (polling up to 10 minutes). The forwarded post is the archive copy, and its channel link goes to the operator notification.

A recording message carries no channel name or title, so the app matches it strictly: video file only (each recording also drops an audio-only twin), duration within max(60 s, 10%) of the stream segment, landed after the stream ended, and never forwarded before (Telegram can deliver one recording several times; the app stores each forwarded file's size-and-duration fingerprint in `telegram_forwarded_recording_keys`). A file that also matches a recent segment of another channel goes to neither: the app keeps each finished segment on record for 30 minutes in `telegram_recording_claims`, across restarts, so the guard holds even after a competing wait times out. A missing archive is better than another channel's recording in the wrong channel.

Public channels (with a `@username`) have a small per-account cap, so auto-create makes private channels. Join them with an invite link from the Telegram app.

To use a channel that exists already, add its peer id by hand and turn auto-create off if you want a missing entry to fail instead of creating a channel.

## Resume after an ingest failure

An ingest can die mid-stream: the RTMP connection breaks while the source stream goes on. The default behavior ends the Telegram call at once, and the restart starts a new call, so one source stream becomes several calls and several recordings.

`telegram_live.resume_hold_seconds` turns resume on. Set it to the longest break you want to bridge, in seconds. `0` (the default) turns the whole feature off. Resume works in two layers:

1. **In place.** The feeder (the ffmpeg that sends to Telegram) respawns against the same call after `telegram_live.resume_retry_delay_seconds` (default 5). It may respawn `telegram_live.resume_max_retries` times in a row (default 3). A minute of clean feeding resets the count. The chunk that failed is lost, so the live stream has a gap of seconds. The call and its server-side recording go on.
2. **Held call.** When the capture still dies, the app does not end the call. It holds the call open for `resume_hold_seconds`. The next start for that channel feeds the held call again: no new call, no second recording start, and the end of the stream still produces one recording. A held call that no start takes is ended when its time runs out, and its recording is forwarded then, as usual. A call that was already a reuse and fails again is ended at once: it is dead, and holding it would loop.

A clean source end (the broadcaster stops) always ends the call at once and forwards the recording, with or without resume.

Telegram keeps an unfed RTMP call open and keeps its server-side recording running: in a live test the call was still open after 12 minutes with no input, a new feed on the same address continued it, and the recording held both fed parts (60 s + 60 s made a 118.9 s file). The recording joins what it got and cuts the silent gap out; it does not pad the gap. So a resumed stream stays one archive, a little shorter than the wall-clock stream. No keep-alive feed is needed during a hold, unlike YouTube.

## Light restreaming

Use mode `telegram` for restream only. The app then writes no disk file. It also skips the remux and the thumbnail at stream end. Mode `telegram_both` writes a disk file in the same read loop, so it costs disk bandwidth per stream.

Each restream copies the source video. It does not encode video. The audio track also needs no encoder by default: `telegram_live.audio_mode` is `copy`. Twitch, Kick, and Niconico renditions carry AAC audio, so ffmpeg sends that track unchanged. A copy feeder that dies at once retries once with an encoded feeder on the same ingest. Set `"audio_mode": "encode"` only for a source with no AAC track. See [Settings](configuration.md).

For a restream-only deployment, turn chat capture off. Set `record_chat` to `false` and `telegram_live.post_chat_log` to `false`. The app then starts no chat recorder per channel and posts no chat log file. Keep `telegram_live.record` at `false`. The app then starts no server-side recording, and no task polls Saved Messages for the file afterwards.

Set `max_concurrent_telegram_streams` to a limit the host can feed. The limit stops the monitor from starting restreams that the host cannot carry. A lower `preferred_quality` cuts network traffic per restream, not CPU: the video path is a copy at every quality.

## Limits

- One live stream per Telegram channel. A second start on the same channel would end the first, so each source needs its own channel.
- Telegram gives no daily create quota and no split rule like YouTube. `max_concurrent_telegram_streams` still caps parallel restreams, for the uplink and the host.
- Telegram keeps no archive and no replay link. Use `telegram_both` when you need a copy.
- `telegram_live.record` starts the Telegram server-side recording. The file lands in the account's Saved Messages when the stream ends. A long stream can pass the Telegram file size cap (2 GB, or 4 GB with Premium), so the default is off.
- Fast channel creates can hit a Telegram rate limit. A failed create stops that start and logs the error. The next monitor cycle tries again.

## Commands

- `/mode [channel] telegram` or `telegram_both` sets the output mode.
- `/maxtelegram <n>` sets the parallel restream cap (`0` = unlimited).
- The control API and the web panel expose the same settings.
