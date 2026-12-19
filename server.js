// HeartLink server: anonymous male <-> female matching + live chat + admin API
// Founder: Abir, DIU CSE
const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || crypto.randomBytes(4).toString('hex');
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'users.json');
const BOTS_FILE = path.join(DATA_DIR, 'bots.json');
const AUTO_BAN_REPORTS = 5; // distinct reporters before automatic ban
const BOT_WAIT_MIN = 3500, BOT_WAIT_MAX = 6500; // ms a real user waits for a real partner before a bot is offered

let EDITION = { edition: 'diu', requireStudent: true };
try { EDITION = JSON.parse(fs.readFileSync(path.join(__dirname, 'edition.json'), 'utf8')); } catch (_) { /* default */ }

const app = express();
app.set('trust proxy', true);
app.use(express.json({ limit: '10kb' }));
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 1024 * 1024 });

// ---------- state ----------
const users = new Map(); // uid -> real user record
const queues = { male: [], female: [] };
const stats = { totalMatches: 0, totalMessages: 0, botMatches: 0, totalPhotos: 0 };
const MAX_IMG_CHARS = 700000; // ~500 KB of JPEG, photos are relayed only, never stored
let botsEnabled = true;
let bots = []; // {id, alias, gender, age, interests, chats}

const DEFAULT_BOTS = [
  ['NilaChaya', 'female', 20, ['Music', 'Books']], ['RimJhim', 'female', 21, ['Movies', 'Food']],
  ['MoonPari', 'female', 19, ['Art', 'Travel']], ['Sraboni', 'female', 22, ['Poetry', 'Photography']],
  ['Meghla', 'female', 20, ['Music', 'Travel']], ['AuroraSky', 'female', 23, ['Coding', 'Gaming']],
  ['NightOwl', 'male', 22, ['Gaming', 'Coding']], ['Rahat47', 'male', 23, ['Cricket', 'Music']],
  ['StarBoy', 'male', 21, ['Movies', 'Travel']], ['Shourov', 'male', 24, ['Fitness', 'Food']],
  ['AbeerX', 'male', 22, ['Photography', 'Books']], ['ZihadBlue', 'male', 23, ['Cricket', 'Gaming']],
];

function loadData() {
  try {
    const raw = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    (raw.users || []).forEach((u) => {
      users.set(u.uid, { ...u, ws: null, status: 'offline', partner: null, reporters: new Set(u.reporters || []) });
    });
    Object.assign(stats, raw.stats || {});
  } catch (_) { /* first run */ }
  try {
    const b = JSON.parse(fs.readFileSync(BOTS_FILE, 'utf8'));
    bots = b.list || []; botsEnabled = b.enabled !== false;
  } catch (_) {
    bots = DEFAULT_BOTS.map(([alias, gender, age, interests]) => ({ id: 'b' + crypto.randomBytes(4).toString('hex'), alias, gender, age, interests, chats: 0 }));
    saveBots();
  }
}
function saveBots() {
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.writeFileSync(BOTS_FILE, JSON.stringify({ enabled: botsEnabled, list: bots })); } catch (e) { console.error('bots save failed', e.message); }
}
let saveTimer = null;
function saveSoon() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const out = {
        stats,
        users: [...users.values()].map((u) => ({
          uid: u.uid, alias: u.alias, gender: u.gender, age: u.age, interests: u.interests, ip: u.ip,
          joinedAt: u.joinedAt, lastSeen: u.lastSeen, msgs: u.msgs, matches: u.matches,
          reports: u.reports, banned: u.banned, reporters: [...u.reporters],
        })),
      };
      fs.writeFileSync(DATA_FILE, JSON.stringify(out));
    } catch (e) { console.error('save failed', e.message); }
  }, 2000);
}
loadData();

// ---------- helpers ----------
const send = (ws, obj) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); };
const validUid = (s) => typeof s === 'string' && /^[A-Za-z0-9_-]{8,64}$/.test(s);
const clean = (s, n) => String(s || '').replace(/[^\p{L}\p{N} _.-]/gu, '').trim().slice(0, n);
const ADJ = ['Moon', 'Star', 'Silent', 'Velvet', 'Golden', 'Misty', 'Neon', 'Cosmic', 'Dream', 'Rose', 'Amber', 'Ocean'];
const NOUN = ['Owl', 'Fox', 'Wave', 'Cloud', 'Spark', 'Petal', 'Breeze', 'Comet', 'Lily', 'Falcon', 'Echo', 'Pearl'];
const pick = (a) => a[Math.floor(Math.random() * a.length)];
const randomAlias = () => pick(ADJ) + pick(NOUN) + Math.floor(100 + Math.random() * 900);
const isOnline = (u) => u.ws && u.ws.readyState === 1;
const isBotId = (id) => typeof id === 'string' && id.startsWith('bot:');
const getBot = (id) => bots.find((b) => 'bot:' + b.id === id);

function clearBotTimers(u) {
  if (u.botWait) { clearTimeout(u.botWait); u.botWait = null; }
  (u.botTimers || []).forEach(clearTimeout); u.botTimers = [];
}
function removeFromQueues(u) {
  queues.male = queues.male.filter((x) => x !== u.uid);
  queues.female = queues.female.filter((x) => x !== u.uid);
  if (u.botWait) { clearTimeout(u.botWait); u.botWait = null; }
}
function common(a, b) {
  const set = new Set(b.interests.map((x) => x.toLowerCase()));
  return a.interests.filter((x) => set.has(x.toLowerCase()));
}
const publicProfile = (u, other) => ({ alias: u.alias, gender: u.gender, age: u.age, interests: u.interests, common: common(u, other) });

// ---------- matching ----------
function enqueue(u) {
  removeFromQueues(u);
  u.status = 'waiting';
  queues[u.gender].push(u.uid);
  send(u.ws, { t: 'waiting' });
  tryMatch();
  if (u.status === 'waiting' && botsEnabled && bots.length) {
    u.botWait = setTimeout(() => matchBot(u), BOT_WAIT_MIN + Math.random() * (BOT_WAIT_MAX - BOT_WAIT_MIN));
  }
}

function tryMatch() {
  const ms = queues.male.map((id) => users.get(id)).filter((u) => u && isOnline(u));
  const fs_ = queues.female.map((id) => users.get(id)).filter((u) => u && isOnline(u));
  for (const m of ms) {
    for (const f of fs_) {
      if (m.status !== 'waiting' || f.status !== 'waiting') continue;
      if (m.lastPartner === f.uid || f.lastPartner === m.uid) continue; // avoid instant rematch
      pair(m, f);
      break;
    }
  }
}

function pair(a, b) {
  removeFromQueues(a); removeFromQueues(b);
  a.status = b.status = 'chatting';
  a.partner = b.uid; b.partner = a.uid;
  a.matches++; b.matches++; stats.totalMatches++;
  send(a.ws, { t: 'matched', partner: publicProfile(b, a) });
  send(b.ws, { t: 'matched', partner: publicProfile(a, b) });
  saveSoon();
}

function matchBot(u) {
  u.botWait = null;
  if (u.status !== 'waiting' || !isOnline(u) || !botsEnabled) return;
  const want = u.gender === 'male' ? 'female' : 'male';
  let pool = bots.filter((b) => b.gender === want);
  if (!pool.length) return; // keep waiting for a real person
  const fresh = pool.filter((b) => 'bot:' + b.id !== u.lastPartner);
  if (fresh.length) pool = fresh;
  const bot = pick(pool);
  removeFromQueues(u);
  u.status = 'chatting'; u.partner = 'bot:' + bot.id; u.botState = { n: 0, used: new Set(), buf: [], q: [], running: false, first: true, last: null, debounce: null, lang: EDITION.edition === 'global' ? 'en' : 'bn' };
  u.matches++; bot.chats = (bot.chats || 0) + 1; stats.totalMatches++; stats.botMatches++;
  send(u.ws, { t: 'matched', partner: publicProfile({ ...bot, interests: bot.interests }, u) });
  // the bot waits for the user to speak first and only answers what it is asked
  saveSoon();
}

function endChat(u, notifyPartner = true) {
  if (!u.partner) return;
  clearBotTimers(u);
  if (isBotId(u.partner)) { u.lastPartner = u.partner; u.partner = null; return; }
  const p = users.get(u.partner);
  u.lastPartner = u.partner;
  u.partner = null;
  if (p && p.partner === u.uid) {
    p.partner = null;
    p.lastPartner = u.uid;
    p.status = isOnline(p) ? 'idle' : 'offline';
    if (notifyPartner) send(p.ws, { t: 'partner_left' });
  }
}

// ---------- bot conversation ----------
// The bot never starts talking and never adds extra topics. It only answers what the other person
// actually wrote (greeting, how are you, name, age, department, ...), in short human-sized messages.
const DEPTS = { female: ['NFE', 'Law', 'English'], male: ['CSE', 'SWE', 'BBA', 'EEE', 'Civil'] };
const hstr = (s) => { let h = 7; for (const c of String(s)) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h; };
const ord = (n) => (n === 2 ? '2nd' : n === 3 ? '3rd' : n + 'th');
function botFacts(bot) {
  const h = hstr(bot.id + bot.alias);
  const list = DEPTS[bot.gender] || DEPTS.male;
  const fem = bot.gender === 'female';
  return {
    alias: bot.alias, age: bot.age, dept: bot.dept || list[h % list.length], sem: ord(3 + ((h >> 3) % 7)),
    g: fem ? 'girl' : 'boy', gb: fem ? 'meye' : 'chele', gs: fem ? 'f' : 'm',
  };
}

// en = English, bn = Bengali in Latin letters (Banglish), bs = Bengali script (falls back to bn)
const T = {
  greet: { en: ['hi', 'hello', 'hey', 'hi 🙂'], bn: ['hi', 'hello', 'hey', 'hii'], bs: ['হাই', 'হ্যালো', 'হাই 🙂'] },
  salam: { en: ['walaikum assalam', 'walaikum assalam 🙂'], bn: ['walaikum assalam', 'walaikum assalam 🙂'], bs: ['ওয়ালাইকুম আসসালাম'] },
  how: { en: ['good, you?', 'doing good, you?', 'all good, you?', 'fine, you?'], bn: ['valo, tumi?', 'valo achi, tumi?', 'alhamdulillah valo, tumi?', 'moti muti valo, tumi?'], bs: ['ভালো, তুমি?', 'ভালো আছি, তুমি?', 'আলহামদুলিল্লাহ ভালো, তুমি?'] },
  doing: { en: ['nothing much, you?', 'just chilling, you?', 'just scrolling, you?'], bn: ['kichu na, tumi?', 'boshe achi, tumi?', 'kichu na, adda dicchi, tumi?'], bs: ['কিছু না, তুমি?', 'বসে আছি, তুমি?'] },
  name: { en: ['{alias}, you?', '{alias}, yours?'], bn: ['{alias}, tomar?', 'amar nam {alias}, tomar?'], bs: ['{alias}, তোমার?'] },
  age: { en: ['{age}, you?', '{age}'], bn: ['{age}, tomar?', '{age}'], bs: ['{age}, তোমার?'] },
  dept: { en: ['{dept}, you?', 'I study {dept}', '{dept}'], bn: ['{dept}, tumi?', '{dept} e pori', '{dept}'], bs: ['{dept} তে পড়ি, তুমি?', '{dept}'] },
  sem: { en: ['{sem} semester', '{sem} semester, you?'], bn: ['{sem} semester', '{sem} semester e, tumi?'], bs: ['{sem} সেমিস্টার'] },
  uni: { diu: { en: ['DIU', 'Daffodil (DIU)'], bn: ['DIU', 'Daffodil (DIU)'] }, global: { en: ['a university in Dhaka', 'Dhaka'], bn: ['Dhaka r ekta uni te', 'Dhaka'] } },
  from: { en: ['Dhaka', 'Dhaka, you?'], bn: ['Dhaka, tumi?', 'Dhakay thaki'], bs: ['ঢাকা, তুমি?'] },
  gender: { en: ['{g}', '{g} 🙂'], bn: ['{gb}', 'ami {gb}'] },
  asl: { en: ['{age}/{gs}/Dhaka'], bn: ['{age}/{gs}/Dhaka'] },
  ate: { en: ['yeah just ate, you?', 'not yet, you?'], bn: ['hya khaiyechi, tumi?', 'na ekhono khai nai, tumi?'] },
  contact: { en: ['not sharing that here 🙂', 'I keep that private'], bn: ['eta share korbo na 🙂', 'eta private rakhi'] },
  photoask: { en: ['not sharing pics, staying anonymous 🙂', 'no pics here 🙂'], bn: ['photo dibo na, anonymous thakai bhalo 🙂', 'chobi dei na ekhane 🙂'] },
  botq: { en: ["I'm an automated companion account 😅 tap Skip if you'd like a real person"], bn: ['ami ekta automated companion account 😅 real manush chaile Skip koro'] },
  love: { en: ['haha we just met 😅', 'slow down 😅'], bn: ['arey eto taratari 😅', 'ekhoni? 😅'] },
  compliment: { en: ['aww thanks 😊', 'thank you 😊'], bn: ['thanks 😊', 'dhonnobad 😊'], bs: ['ধন্যবাদ 😊'] },
  thanks: { en: ['welcome 🙂', 'anytime'], bn: ['welcome 🙂', 'its ok 🙂'], bs: ['স্বাগতম 🙂'] },
  meet: { en: ['nice to meet you too 🙂'], bn: ['ami o 🙂', 'amar o valo laglo 🙂'] },
  bye: { en: ['okay bye, take care', 'bye 🙂'], bn: ['acha bye, valo theko', 'ok bye 🙂'] },
  fine: { en: ['nice', 'good 🙂', 'great'], bn: ['acha valo', 'good 🙂', 'valo'], bs: ['ভালো 🙂', 'আচ্ছা ভালো'] },
  ack: { en: ['hmm', 'okay', 'ohh', 'acha'], bn: ['hmm', 'acha', 'okay', 'ohh', 'achaa'] },
  laugh: { en: ['😄', 'haha', '😅', 'hehe'], bn: ['😄', 'haha', '😅', 'hehe'] },
  emoji: { en: ['🙂', '😊', '😄'], bn: ['🙂', '😊', '😄'] },
  photo: { en: ['nice 🙂', 'oh nice', 'looks good'], bn: ['darun 🙂', 'nice', 'valo'] },
  echo_how: { en: ['me too 🙂', 'same here'], bn: ['ami o valo 🙂', 'ami o'], bs: ['আমিও ভালো 🙂'] },
  unk_q: { en: ['not sure 😅', 'hmm no idea', 'idk haha'], bn: ['jani na to 😅', 'bolte parchi na', 'bhabini kokhono 😅'] },
};

const STRONG_ORDER = ['contact', 'photoask', 'botq', 'love', 'bye', 'thanks', 'compliment', 'meet', 'asl', 'gender', 'name', 'age', 'sem', 'uni', 'dept', 'ate', 'doing', 'how', 'from'];
const INTENTS = [
  ['contact', /(phone|number|whatsapp|\bwa\b|facebook|\bfb\b|insta|messenger|telegram|snap|address|bkash|nagad|taka|money|\blink\b|nombor|\bnum\b|\bimo\b|\bid\b|\bcall\b)/],
  ['photoask', /(\bpics?\b|\bphotos?\b|selfie|\bchobi\b|ছবি|\bdp\b|dekhao|video call)/],
  ['botq', /(\bbots?\b|robot|\bai\b|\bfake\b|are you real|r u real|real (manush|person|human)|ki manush|human naki|chatgpt|asol(e)? ki)/],
  ['love', /(love you|i love|ভালোবাসি|bhalobashi|valobashi|propose|crush|girlfriend|boyfriend|\bgf\b|\bbf\b|relationship|\bdate\b|marry|\bbiye\b)/],
  ['bye', /(\bbye\b|\btata\b|good ?night|allah hafez|khoda hafez|\bcya\b|\bgtg\b|ghumabo|ghumai)/],
  ['thanks', /(thank|thx|dhonnobad|dhonnyobad|shukriya|ধন্যবাদ)/],
  ['compliment', /(beautiful|\bcute\b|sundor|sundori|handsome|\bsmart\b|pretty|gorgeous|nice (name|dp)|lovely)/],
  ['meet', /(nice to meet|pleased to meet|kotha bole valo|valo laglo)/],
  ['asl', /(\ba\/?s\/?l\b)/],
  ['gender', /(boy or girl|girl or boy|girl naki|boy naki|meye naki|chele naki|are you (a )?(girl|boy|male|female|man|woman)|\bm or f\b|male or female|tumi ki (meye|chele))/],
  ['name', /(your name|ur name|tomar nam|tomar naam|\bnaam\b|\bnam\b|\bname\b|নাম)/],
  ['age', /(\bage\b|boyos|bayos|boyosh|how old|বয়স)/],
  ['sem', /(semester|\bbatch\b|which year|kon year|konta year|\bintake\b)/],
  ['uni', /(university|\buni\b|varsity|college|ভার্সিটি)/],
  ['dept', /(\bdept\b|department|\bsubject\b|\bmajor\b|\bcse\b|\beee\b|\bbba\b|\bswe\b|\bnfe\b|\bllb\b|what do you (do|study)|what are you studying|ki (poro|pora)\b|ki koro\b|ki niye|konta poro|kon (dept|subject)|\bporo\b|\bpori\b|porcho|porish|porashona|\bstudy|\bjob\b|পড়)/],
  ['ate', /(khaiso|khaischo|khaiyecho|khaiyesho|khaicho|khaisos|khaiya|\blunch\b|\bdinner\b|breakfast|have you eaten|did you eat|খেয়েছ)/],
  ['doing', /(\bwyd\b|what are you doing|what r u doing|what('s| is) up|wassup|\bsup\b|ki kor(cho|chi|so|sho|os|tesho|tesen|tasho)|kisu kor|kichu kor|ekhon ki|ki koros|কি করছ)/],
  ['how', /(how are|how r (u|you)|\bhru\b|how'?s it going|how you doing|\bkemon\b|\bkmn\b|ki khobor|khobor ki|\bkhobor\b|কেমন|how was your day|din kemon)/],
  ['from', /(where are you from|where do you live|where r u from|from where|kothay thako|kothay thaka|kothaye thako|bari kothay|kothay bari|kon (jela|area|city)|\blocation\b|কোথায়)/],
  // weak / short replies
  ['ack', /^(wa)?walaikum\s?\w*salam\b.*$/],
  ['greet', /^(hi+|hello+|hey+|hlw|helo|hola|hii+|yo|assalam\w*|salam|slm|সালাম|হাই|হ্যালো)\b/],
  ['fine', /^(ami |i am |i'm |im )?(o |also )?(valo|bhalo|fine|good|great|alhamdulillah|moti muti|thik)( achi| ache| ase| acho)?[\s.,!]*(tumi\??|you\??|u\??|tomar\??)?[\s.!?]*$/],
  ['echo', /^(and |ar |r )?(you|u|tumi|tmi|tui|apni|wbu|hbu|tomar|what about you)[\s?!.]*$/],
  ['laugh', /^(?:(?:ha){2,}h?|(?:he){2,}|lol+|lmao|rofl|hh+|[😂🤣😆😄😅😁😀]|\s|[.!?])+$/u],
  ['emoji', /^[\p{Extended_Pictographic}\s\u200d\ufe0f]+$/u],
  ['yes', /^(yes|yeah|yep|haa?|hya|hm+|hmm+|ok+|okay|acha+|accha|oh+|ou|o|bujhlam|thik ache|sure|true|right|haan|han|na|no|nope|nah|noo|nai)[\s.!]*$/],
];
const WEAK_ORDER = ['greet', 'fine', 'echo', 'laugh', 'emoji', 'yes', 'ack'];
const BANGLISH = /\b(tumi|tomar|tmi|acho|achho|kemon|kmn|ki|koro|korcho|kor|nam|naam|boyos|kothay|thako|valo|bhalo|ami|amar|apni|apnar|khobor|ache|ase|hobe|keno|kisu|kichu|dao|dibo|bolo|shuno|poro|pori|kon|koto|kotha|ekta|nai|nei|achi|na)\b/;

function detect(s) {
  const found = [];
  for (const [key, re] of INTENTS) { const m = re.exec(s); if (m) found.push([m.index, key]); }
  found.sort((a, b) => a[0] - b[0]);
  return [...new Set(found.map((x) => x[1]))];
}
function updateLang(st, raw) {
  if (/[\u0980-\u09FF]/.test(raw)) st.lang = 'bs';
  else if (BANGLISH.test(raw.toLowerCase())) st.lang = 'bn';
  else if (/[a-z]/i.test(raw) && raw.trim().split(/\s+/).length >= 2) st.lang = 'en';
}
function pickT(st, key, facts) {
  let pool = T[key];
  if (key === 'uni') pool = T.uni[EDITION.edition === 'global' ? 'global' : 'diu'];
  if (!pool) return '';
  const arr = pool[st.lang] || pool.bn || pool.en;
  const unused = arr.filter((x) => !st.used.has(key + x));
  const s = pick(unused.length ? unused : arr);
  st.used.add(key + s);
  return s.replace(/\{(\w+)\}/g, (_, k) => (facts[k] != null ? facts[k] : ''));
}

function schedule(u, delay, fn) {
  const t = setTimeout(() => { u.botTimers = (u.botTimers || []).filter((x) => x !== t); fn(); }, delay);
  (u.botTimers = u.botTimers || []).push(t);
  return t;
}
function botSay(u, bot, text) {
  if (!isOnline(u) || u.partner !== 'bot:' + bot.id) return;
  send(u.ws, { t: 'typing', on: false });
  send(u.ws, { t: 'msg', text, ts: Date.now() });
}
// sends queued reply parts one by one, with a human-like "reading" pause and typing time
function runQueue(u, bot) {
  const st = u.botState;
  if (!st || u.partner !== 'bot:' + bot.id) return;
  const text = st.q.shift();
  if (!text) { st.running = false; return; }
  st.running = true;
  const read = (st.first ? 1000 : 400) + Math.random() * 900; st.first = false;
  const type = Math.min(450 + text.length * 65, 3800) + Math.random() * 500;
  schedule(u, read, () => send(u.ws, { t: 'typing', on: true }));
  schedule(u, read + type, () => { botSay(u, bot, text); runQueue(u, bot); });
}
const PHOTO = '\u0000photo';
// called for every message from the user; waits a moment so several quick messages are answered together
function botReply(u, bot, text) {
  const st = u.botState;
  st.buf.push(text);
  if (st.debounce) { clearTimeout(st.debounce); }
  st.debounce = setTimeout(() => { st.debounce = null; botCompose(u, bot); }, 900 + Math.random() * 500);
  (u.botTimers = u.botTimers || []).push(st.debounce);
}
function botCompose(u, bot) {
  const st = u.botState; if (!st || u.partner !== 'bot:' + bot.id) return;
  const msgs = st.buf.splice(0); const facts = botFacts(bot);
  let keys = [], photo = false, unkQ = false, unk = false;
  for (const raw of msgs) {
    if (raw === PHOTO) { photo = true; continue; }
    updateLang(st, raw);
    const s = raw.toLowerCase().trim();
    let ks = detect(s);
    if (/nice name|valo nam|sundor nam/.test(s)) ks = ks.filter((k) => k !== 'name');
    if (!ks.length) { if (/\?\s*$/.test(s)) unkQ = true; else unk = true; }
    ks.forEach((k) => { if (!keys.includes(k)) keys.push(k); });
  }
  let strong = STRONG_ORDER.filter((k) => keys.includes(k));
  if (!strong.length && keys.includes('echo') && st.last) strong = [st.last === 'how' ? 'echo_how' : st.last];
  const salam = keys.includes('greet') && /salam|সালাম/.test(msgs.join(' ').toLowerCase());
  let parts;
  if (strong.length) {
    parts = strong.slice(0, 3);
    if (salam) parts = ['salam', ...parts].slice(0, 3);
  } else if (photo) parts = ['photo'];
  else {
    const weak = WEAK_ORDER.find((k) => keys.includes(k));
    const wk = { echo: 'ack', yes: 'ack' }[weak] || weak;
    parts = [salam ? 'salam' : wk || (unkQ ? 'unk_q' : 'ack')];
  }
  const out = parts.map((k) => pickT(st, k, facts)).filter(Boolean);
  if (strong.length) st.last = strong[strong.length - 1];
  // only the final part keeps the "and you?" tail, earlier parts are trimmed so it reads naturally
  for (let i = 0; i < out.length - 1; i++) out[i] = out[i].replace(/,?\s*(you|yours|tumi|tomar)\?$/i, '');
  st.q.push(...out);
  if (!st.running) runQueue(u, bot);
}

// ---------- websocket ----------
const onlineCount = () => [...users.values()].filter(isOnline).length;
function broadcastOnline() {
  const n = onlineCount();
  wss.clients.forEach((c) => send(c, { t: 'online', n }));
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim();
  ws.tokens = 8; // message rate limit bucket
  ws.imgTokens = 3; // photo rate limit bucket
  ws.lastFind = 0;
  let me = null;

  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'join') {
      if (!validUid(m.uid)) return send(ws, { t: 'error', msg: 'Invalid session. Please refresh.' });
      const gender = m.gender === 'male' || m.gender === 'female' ? m.gender : null;
      const age = parseInt(m.age, 10);
      if (!gender) return send(ws, { t: 'error', msg: 'Please choose your gender.' });
      if (!(age >= 18 && age <= 80)) return send(ws, { t: 'error', msg: 'You must be 18 or older.' });
      if (m.consent !== true) return send(ws, { t: 'error', msg: 'Please accept the rules to continue.' });
      if (EDITION.requireStudent && m.student !== true) return send(ws, { t: 'error', msg: 'This site is only for Daffodil International University students.' });

      let u = users.get(m.uid);
      if (u && u.banned) return send(ws, { t: 'banned' });
      if (!u) {
        u = { uid: m.uid, joinedAt: Date.now(), msgs: 0, matches: 0, reports: 0, banned: false, reporters: new Set(), partner: null, lastPartner: null };
        users.set(u.uid, u);
      }
      if (u.ws && u.ws !== ws) { endChat(u); removeFromQueues(u); clearBotTimers(u); try { u.ws.close(); } catch (_) {} }
      else if (u.ws === ws) { endChat(u); removeFromQueues(u); clearBotTimers(u); }
      u.ws = ws; me = u;
      u.alias = clean(m.alias, 20) || randomAlias();
      u.gender = gender; u.age = age; u.ip = ws.ip;
      u.interests = (Array.isArray(m.interests) ? m.interests : []).slice(0, 5).map((x) => clean(x, 20)).filter(Boolean);
      u.lastSeen = Date.now(); u.status = 'idle';
      send(ws, { t: 'joined', alias: u.alias, online: onlineCount() });
      saveSoon(); broadcastOnline();
      return;
    }

    if (!me) return;
    me.lastSeen = Date.now();
    if (me.banned) return send(ws, { t: 'banned' });

    switch (m.t) {
      case 'find': case 'next': {
        const now = Date.now();
        if (now - ws.lastFind < 700) return; // stop skip spamming
        ws.lastFind = now;
        endChat(me); enqueue(me); break;
      }
      case 'cancel':
        removeFromQueues(me); me.status = 'idle'; send(ws, { t: 'idle' }); break;
      case 'leave':
        endChat(me); removeFromQueues(me); me.status = 'idle'; send(ws, { t: 'idle' }); break;
      case 'typing': {
        const p = me.partner && !isBotId(me.partner) && users.get(me.partner);
        if (p) send(p.ws, { t: 'typing', on: !!m.on });
        break;
      }
      case 'msg': {
        const text = String(m.text || '').trim().slice(0, 500);
        if (!me.partner || !text) return;
        if (ws.tokens <= 0) return send(ws, { t: 'slow' });
        ws.tokens--;
        me.msgs++; stats.totalMessages++;
        if (isBotId(me.partner)) {
          const bot = getBot(me.partner);
          if (bot) botReply(me, bot, text);
          break;
        }
        const p = users.get(me.partner);
        if (p) send(p.ws, { t: 'msg', text, ts: Date.now() }); // content is relayed, never stored
        break;
      }
      case 'img': {
        const data = m.data;
        if (!me.partner || typeof data !== 'string' || data.length > MAX_IMG_CHARS) return;
        if (!/^data:image\/jpeg;base64,\/9j\/[A-Za-z0-9+\/=]+$/.test(data)) return; // JPEG only
        if (ws.imgTokens <= 0) return send(ws, { t: 'slow' });
        ws.imgTokens--;
        me.msgs++; stats.totalPhotos++;
        if (isBotId(me.partner)) {
          const bot = getBot(me.partner);
          if (bot) botReply(me, bot, PHOTO);
          break;
        }
        const p = users.get(me.partner);
        if (p) send(p.ws, { t: 'img', data, ts: Date.now() }); // relayed only, never stored
        break;
      }
      case 'report': {
        if (!me.partner) return;
        send(ws, { t: 'reported' });
        if (isBotId(me.partner)) return;
        const p = users.get(me.partner);
        if (!p || p.reporters.has(me.uid)) return;
        p.reporters.add(me.uid); p.reports = p.reporters.size;
        if (p.reports >= AUTO_BAN_REPORTS) banUser(p);
        saveSoon();
        break;
      }
    }
  });

  ws.on('close', () => {
    if (!me || me.ws !== ws) return;
    endChat(me); removeFromQueues(me); clearBotTimers(me);
    me.status = 'offline'; me.lastSeen = Date.now(); me.ws = null;
    saveSoon(); broadcastOnline();
  });
});

function banUser(u) {
  u.banned = true;
  endChat(u); removeFromQueues(u);
  if (u.ws) { send(u.ws, { t: 'banned' }); u.status = 'idle'; }
  saveSoon();
}

// message rate limit: bucket refills ~4 messages/sec
setInterval(() => { wss.clients.forEach((ws) => { ws.tokens = Math.min(8, ws.tokens + 4); }); }, 1000);
setInterval(() => { wss.clients.forEach((ws) => { ws.imgTokens = Math.min(3, (ws.imgTokens || 0) + 1); }); }, 6000);
// heartbeat: drop dead connections every 30s
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false; ws.ping();
  });
}, 30000);

// ---------- public ----------
app.get('/api/online', (_req, res) => res.json({ online: onlineCount() }));
app.get('/api/config', (_req, res) => res.json(EDITION));

// ---------- admin ----------
const tokens = new Map(); // token -> expiry
const attempts = new Map(); // ip -> {n, reset}
const adminAuth = (req, res, next) => {
  const t = req.get('x-admin-token');
  const exp = t && tokens.get(t);
  if (!exp || exp < Date.now()) return res.status(401).json({ error: 'unauthorized' });
  next();
};

app.post('/api/admin/login', (req, res) => {
  const ip = req.ip;
  const a = attempts.get(ip) || { n: 0, reset: Date.now() + 10 * 60 * 1000 };
  if (Date.now() > a.reset) { a.n = 0; a.reset = Date.now() + 10 * 60 * 1000; }
  if (a.n >= 10) return res.status(429).json({ error: 'Too many attempts. Restart the server or wait 10 minutes.' });
  const given = Buffer.from(String(req.body.password || ''));
  const real = Buffer.from(ADMIN_PASSWORD);
  const ok = given.length === real.length && crypto.timingSafeEqual(given, real);
  if (!ok) { a.n++; attempts.set(ip, a); return res.status(401).json({ error: 'Wrong password' }); }
  attempts.delete(ip);
  const token = crypto.randomBytes(24).toString('hex');
  tokens.set(token, Date.now() + 12 * 3600 * 1000);
  res.json({ token });
});

app.get('/api/admin/stats', adminAuth, (_req, res) => {
  const all = [...users.values()];
  const online = all.filter(isOnline);
  const botChats = online.filter((u) => isBotId(u.partner)).length;
  const humanChatting = online.filter((u) => u.status === 'chatting' && !isBotId(u.partner)).length;
  res.json({
    totalUsers: all.length,
    online: online.length,
    male: all.filter((u) => u.gender === 'male').length,
    female: all.filter((u) => u.gender === 'female').length,
    onlineMale: online.filter((u) => u.gender === 'male').length,
    onlineFemale: online.filter((u) => u.gender === 'female').length,
    waiting: online.filter((u) => u.status === 'waiting').length,
    chatting: humanChatting,
    activeChats: Math.floor(humanChatting / 2),
    botChats,
    botMatches: stats.botMatches,
    botsOn: botsEnabled ? bots.length : 0,
    totalMatches: stats.totalMatches,
    totalMessages: stats.totalMessages,
    totalPhotos: stats.totalPhotos || 0,
    reported: all.filter((u) => u.reports > 0).length,
    banned: all.filter((u) => u.banned).length,
  });
});

app.get('/api/admin/users', adminAuth, (_req, res) => {
  const list = [...users.values()]
    .sort((a, b) => (b.lastSeen || 0) - (a.lastSeen || 0))
    .slice(0, 2000)
    .map((u) => {
      let partner = null;
      if (u.partner) {
        if (isBotId(u.partner)) { const b = getBot(u.partner); partner = b ? '🤖 ' + b.alias + ' (bot)' : '🤖 bot'; }
        else if (users.get(u.partner)) partner = users.get(u.partner).alias;
      }
      return {
        uid: u.uid, alias: u.alias, gender: u.gender, age: u.age, interests: u.interests, ip: u.ip,
        status: u.banned ? 'banned' : (isOnline(u) ? u.status : 'offline'), partner,
        joinedAt: u.joinedAt, lastSeen: u.lastSeen, msgs: u.msgs, matches: u.matches, reports: u.reports, banned: !!u.banned,
      };
    });
  res.json(list);
});

app.post('/api/admin/ban', adminAuth, (req, res) => {
  const u = users.get(String(req.body.uid));
  if (!u) return res.status(404).json({ error: 'not found' });
  if (req.body.ban === false) { u.banned = false; u.reporters = new Set(); u.reports = 0; saveSoon(); }
  else banUser(u);
  res.json({ ok: true });
});

// bots (fake starter users)
app.get('/api/admin/bots', adminAuth, (_req, res) => res.json({ enabled: botsEnabled, list: bots }));
app.post('/api/admin/bots/toggle', adminAuth, (req, res) => {
  botsEnabled = !!req.body.enabled; saveBots();
  if (!botsEnabled) users.forEach((u) => { if (u.botWait) { clearTimeout(u.botWait); u.botWait = null; } });
  res.json({ enabled: botsEnabled });
});
app.post('/api/admin/bots', adminAuth, (req, res) => {
  if (bots.length >= 60) return res.status(400).json({ error: 'Too many bots' });
  const gender = req.body.gender === 'male' || req.body.gender === 'female' ? req.body.gender : null;
  const age = parseInt(req.body.age, 10);
  const alias = clean(req.body.alias, 20);
  if (!gender || !alias || !(age >= 18 && age <= 60)) return res.status(400).json({ error: 'Need alias, gender and age 18-60' });
  const interests = String(req.body.interests || '').split(',').map((x) => clean(x, 20)).filter(Boolean).slice(0, 5);
  const b = { id: 'b' + crypto.randomBytes(4).toString('hex'), alias, gender, age, interests, chats: 0 };
  bots.push(b); saveBots(); res.json(b);
});
app.delete('/api/admin/bots/:id', adminAuth, (req, res) => {
  const id = String(req.params.id);
  // end any live chat with this bot
  users.forEach((u) => { if (u.partner === 'bot:' + id) { endChat(u); u.status = 'idle'; send(u.ws, { t: 'partner_left' }); } });
  bots = bots.filter((b) => b.id !== id); saveBots(); res.json({ ok: true });
});
app.post('/api/admin/bots/clear', adminAuth, (_req, res) => {
  users.forEach((u) => { if (isBotId(u.partner)) { endChat(u); u.status = 'idle'; send(u.ws, { t: 'partner_left' }); } });
  bots = []; saveBots(); res.json({ ok: true });
});

// ---------- static ----------
app.get('/admin', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'admin.html')));
app.use(express.static(path.join(__dirname, 'public')));

server.listen(PORT, () => {
  console.log(`\n  HeartLink (${EDITION.edition} edition) running  ->  http://localhost:${PORT}`);
  console.log(`  Admin panel        ->  http://localhost:${PORT}/admin`);
  console.log(`  Admin password     ->  ${ADMIN_PASSWORD}${process.env.ADMIN_PASSWORD ? '' : '  (random; set ADMIN_PASSWORD env var to fix it)'}\n`);
});
