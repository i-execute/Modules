# Execute Forge · Open your year in review

Set this up once. Statistics uses **one shared Mini App for your inline bot** and **one Telegram Serverless project**. If the app already exists, reuse it.

## 1. Find your project URL

In Telegram, open **Saved Messages** and send `.cfg Statistics` on its own. If your userbot uses a different command prefix, replace the dot. In the settings form, select **`TGCLOUD_TOKEN`** and enter your Telegram Serverless project’s CLI token, **not** a bot token.

Do not put the token in the command or send it to BotFather. Its saved value is masked by default in the settings form.

For a token in the form `app12345:…`, the project address, also called the **Web App URL**, is `https://app12345.tgcloud.ai/`. A private setup message from your bot may also show it. BotFather needs only that public URL, without `/Feroku/Statistics/`.

## 2. Find the shared app

Send `/myapps` to [@BotFather](https://t.me/BotFather). Select the app for your inline bot and compare its **Web App URL** with the address from step 1. **Already a match?** Copy its **Direct Link** and skip to step 3. Leave any app that opens a different service unchanged.

**If no suitable app exists**, send `/newapp` and answer BotFather’s prompts:

1. **Bot:** select your own inline bot, for example `@Imnot_Firefly_v3_bot`.
2. **Title:** `Feroku`. **Description:** `Modules UI`.
3. **Photo:** download the [black hole cover (JPG, 640 × 360)](https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Statistics/WebApp.jpg). Send it as a **photo**, not a link. [Same cover in this package](./WebApp.jpg).
4. **GIF:** send `/empty` to skip.
5. **Web App URL:** enter **your** project root from step 1: `https://app<APP_ID>.tgcloud.ai/`. [This example for app8288899778](https://app8288899778.tgcloud.ai/) applies to that project only.
6. **Short name:** use `Modules` or another available name. Copy the **Direct Link** from BotFather’s reply.

## 3. Save the link and open the report

Paste the **Direct Link** into **`MINI_APP_LINK`** in Statistics settings. Example: `https://t.me/Imnot_Firefly_v3_bot/Modules`. Use the link to **your** app, without `?startapp=…`. The bot’s profile link and the `tgcloud.ai` address will not work in this field.

In **Saved Messages**, send `.stat` and select **More → Year in review**. The button appears **December 1 through January 10 inclusive**, in the module’s time zone. In early January it shows the previous year. Open the report from the owner’s Telegram account, not a regular browser.

## Read the report

On the cover, tap **Open overview**, then choose a chapter. **Chapters** opens the contents; **Back to overview** returns to the list. To save an image of your highlights, select **Year postcard** in the overview.

- **Active days and streaks:** a day counts if the module recorded at least one message you sent. A day with only incoming messages does not count.
- **Active chats:** chats where the module saw a sent **or** received message. This is not a count of people or of every chat in your account.
- **Total higher than the chart?** The total can include older counts without dates. The monthly chart shows only sent messages that have a date.

## What other people can see

The server returns the annual web report data only to the owner’s Telegram account. The public URL opens the app page. The chat panel works differently: if you run `.stat` in a group, members can see the figures posted to that group. The report includes counts, activity charts and names of frequently used commands and modules. It contains no message text, contact names or chat titles. If you send someone a PNG postcard, they can see the figures in that image.

## If it doesn’t open

- **Telegram opened a different site:** compare the Web App URL in `/myapps` and the Direct Link in `MINI_APP_LINK` with their respective values above. These are different addresses.
- **App not found:** copy the Direct Link again from `/myapps` for your own inline bot. If verification is temporarily unavailable, retry later.
- **After a hosting reset:** open Year in review again. If the page stays unavailable, check your Serverless project. Registering a second Mini App will not restore its files.
- **Sparse data:** the counters reflect what the module observed. It cannot reconstruct your full history before counting began.
