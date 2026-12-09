# YouTube restream and VOD upload

Do this procedure when `output_mode` is `youtube` or `both`, or when you want VOD uploads of finished recordings. The setup wizard runs this flow as one of its steps. It is the recommended path. To run it alone, do the steps that follow.

1. Create a Google Cloud project. Enable the **YouTube Data API v3**.
2. Download an OAuth desktop client as `client_secret.json`. Google gives the steps in [the OAuth client guide](https://developers.google.com/youtube/registering_an_application). Place the file in the data directory before step 4. The default name is `client_secret.json` (`youtube.client_secrets_file` names it).
3. Publish the OAuth consent screen: **Google Cloud Console → APIs & Services → OAuth consent screen → Audience tab → Publishing status → Publish app**.

   While the app is in *Testing*, refresh tokens expire after 7 days and only test users can authorize. Publishing keeps the token valid.
4. Run the one-time authorization flow:

   ```sh
   docker compose run --rm stream-archive stream-archive-setup-youtube
   ```

   The command prints the authorization URL and tries to open it in your browser. No browser runs inside `compose run`, so open the printed URL on your own machine. After you authorize, the redirect page shows "Authorization successful!" and the command saves the token to `youtube_token.json`.
5. If the redirect page does not load (SSH session, headless host, Docker), copy the full URL from the address bar. Paste the URL at the prompt.

Under Docker, the localhost redirect cannot reach the container. Always paste the full URL in that case. The paste fallback is the path, not the exception.

The token refreshes automatically while it is refreshable. If the token expires beyond refresh, run the command again.

## When YouTube blocks new broadcasts

YouTube limits how many broadcasts an account creates. The app guards that limit with a rolling 24-hour create budget and a backoff after very short recordings. While a block runs, a channel in `youtube` mode cannot start on YouTube at all.

Set `youtube.fallback_to_telegram` to `true`, and a blocked start goes to the channel's Telegram channel instead:

```json
"youtube": {
    "fallback_to_telegram": true
}
```

The setting applies at once, with no restart. Telegram live must be on, and the channel needs a Telegram destination, like any Telegram restream. Only channels in `youtube` mode fall back. A `both` channel never does: it already keeps a disk copy.

The fallback recording is a normal Telegram restream. It runs in the channel's Telegram channel, with the server-side recording and the recording forward, like any other Telegram restream. It runs to the end of the stream. Nothing moves it back mid-stream when YouTube frees up. The next start checks YouTube again and uses it when the block is gone.

One limit stays: the block must exist before the fallback can see it. The first start that hits a fresh YouTube limit still tries YouTube. That attempt records to disk instead of restreaming, as today. Once a block stands — a full budget, or the backoff after a short recording — the next starts go to Telegram until YouTube frees up.

## Long restreams

YouTube sets no limit on how long a stream runs, but it archives only a stream of 12 hours or less. A longer stream may not be captured at all. For a restream that can run for a day or more, set a split length:

```json
"youtube": {
    "max_broadcast_hours": 11.83
}
```

`11.83` is 11 hours 50 minutes. From Telegram, `/split 11:50` sets the same value.

At each boundary the app creates the next broadcast while the current one still runs, starts a second encoder on the same source feed, and ends the old broadcast about 20 seconds later. The feed is read once, so the disk file and the chat capture continue without a break. Each part has its own watch link: YouTube cannot move a broadcast to another video, so the app sends the new link in the Telegram alert.

## Many restreams on one host

Each restream copies the source video. It does not encode video. The audio track also needs no encoder by default: `youtube.audio_mode` is `copy`. Twitch and Kick renditions carry AAC audio, so ffmpeg sends that track unchanged. A copy feeder that dies at once retries once with an encoded feeder on the same ingest. Set `"audio_mode": "encode"` only for a source with no AAC track. See [Settings](configuration.md).

For a restream-only deployment, also turn chat capture off. Set `record_chat` to `false` (and `kick.record_chat` to `false` for Kick channels). The app then starts no chat recorder per channel. Set `max_concurrent_youtube_streams` to a limit the host can feed. The limit stops the monitor from starting restreams that the host cannot carry. A lower `preferred_quality` cuts network traffic per restream, not CPU: the video path is a copy at every quality.

Telegram restreams follow the same shape. `telegram_live.audio_mode` defaults to `copy`, and mode `telegram` writes no disk file. See [Light restreaming](telegram-live.md).

The same login enables VOD uploads. The **Upload** button on a recording (Telegram **Recordings** menu and web panel) sends the finished file to YouTube as a video. The title comes from the file name. The privacy follows `youtube.privacy_status`. The per-channel auto-upload (`/vodupload`, panel channel card) uploads each finished recording at once. Each upload costs YouTube API quota: one `videos.insert` call per file.
