# Pie Night Trivia

A party trivia game for your phones: 1,250+ fact-checked multiple-choice questions across six categories,
teams or individuals, "Hot streak" or "Everyone answers" scoring, wedges and pies, category emphasis,
and live play where friends join with a 4-letter room code. No accounts needed.

**Play:** open the website for this repository (Settings → Pages shows the address).

- **Host a live game:** set it up, then share the 4-letter code.
- **Join a game:** enter the code and your name.
- **Play on one phone:** one person reads the questions and taps in everyone's answers. Works offline.

## How live play works
Live games sync through a free public MQTT broker (EMQX, with HiveMQ as a backup) over secure WebSockets.
It needs no sign-up, but it is best-effort: if the broker is down, use one-phone mode. Game data
(player names, picks, scores) passes through that public service, so don't put anything private in names.

## Files
- `index.html`: the app
- `questions.json`: the question bank
- `pn-live.js`: the live-play connection
- `mqtt.min.js`: MQTT client library (MIT licence, from the `mqtt` npm package)

- `qrcode.js`: QR code generator (MIT licence, Kazuhiko Arase)
- `preview.png`: the link-preview picture
