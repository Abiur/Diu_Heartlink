# HeartLink

Anonymous boy-girl matching and chat. Founder: Abir, DIU CSE.

## Run (Windows PowerShell)
```
npm install
$env:ADMIN_PASSWORD = 'yourPassword'
npm start
```
Mac/Linux: `ADMIN_PASSWORD=yourPassword npm start`

- Site:  http://localhost:3000
- Admin: http://localhost:3000/admin

## Editions
`edition.json` decides the edition.
- DIU edition: "Only for Daffodilians" badge and a student checkbox that must be ticked (honour system, no email verification).
- Global edition: open to everyone, no student checkbox.

## Matching
- Male is matched only with Female. Same-gender users never match.
- If no real partner is waiting, after about 4-6 seconds the user is matched with a fake starter user (bot). Real users always get priority.
- Admin panel > "Fake starter users": switch bots off, add, or remove them whenever you want. Delete all once you have enough real users.
- The site consent text tells users that some chats may be with automated companion accounts. Keep it.

## Admin panel sees
Totals, online/waiting/chatting counts, gender ratio, bot chats, and per user: nickname, gender, age, interests, status, current partner, message count, matches, reports, IP, last seen. Ban/unban. Message contents are never stored or shown.
Data is saved in the `data/` folder.

## Deploy
Needs a Node host with WebSocket support (Render, Railway, Fly.io, VPS). Netlify/Vercel/GitHub Pages will not work. Set ADMIN_PASSWORD. Use HTTPS.

## New in this version
- Softer, deeper background (aurora + heart-shaped constellation) with much less colour.
- Bot only answers what the other person wrote, in short messages, and never starts a topic. Female bots say NFE / Law / English, male bots CSE / SWE / BBA / EEE / Civil (edit `DEPTS` in server.js). If someone sincerely asks "are you a bot", it answers honestly.
- Skip button under the chat: ends this chat and instantly matches a new person.
- Photo share (camera button): compressed to JPEG in the browser, relayed once, never stored. Received photos are blurred until tapped.
- Mobile (iOS/Android): full-screen chat, keyboard-safe layout, 16px inputs (no iOS zoom), auto-reconnect after the phone sleeps.
