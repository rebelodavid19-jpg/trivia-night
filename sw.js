/* Pie Night service worker: web build only (the Claude version never registers one).
   tools/build_web.py fills in VER and FILES. VER is a hash over every file listed here AND this template, so any changed
   file means a new version, a new cache name and a fresh install: nothing can stay stale under an old name.
   Install is all-or-nothing: the page must be this exact build and every file must match its hash, or the new cache is
   thrown away and the version already installed keeps running (never a mixed old/new cache).
   Fetch: cache-first for the page and its versioned files; version.json always goes to the network (that is how an open
   page learns about a new build); the Update button's ?v=<new> navigation goes to the network too. */
const VER = '7fc6c545c4', CACHE = 'pn-' + VER, FILES = [["./", ""], ["questions.json?v=7fc6c545c4", "13dd2485574437888ec28b6b83d3bd3ca47db6f0688b0719c97f1e67ff9f6a74"], ["qrcode.js?v=7fc6c545c4", "18ae399f81182bc9de916e9c77b195df20cc58d6f2d55a62b085a299f1bf1780"], ["mqtt.min.js?v=7fc6c545c4", "4a2d5359a5a08d13740b83745794ac13922619603c63e72d6de84583439d231f"], ["fonts/fredoka.woff2?v=7fc6c545c4", "99d6c78e043710d4f83ed90716779798b7b04eb690f73e0ad0e8f32d1f0e98c2"], ["fonts/nunito.woff2?v=7fc6c545c4", "ba344451eab25b217a165363b1982048a5e5830a0daf36577973955a04cac793"], ["manifest.webmanifest", "023575a3d9615d6b2d16c5c88e3a02124873c0f9814382a7760d724b83eedd21"], ["icon-192.png", "98b2ae1cc6ad8a62fca2bdf75ee4bfdc9d76ab5e0e4ef6e7de61f6ee850fd636"], ["icon-180.png", "fffda83884bf415f95dc7ebef565f96f4bf2f64064dc3be927ff3f7218335e6c"], ["favicon-32.png", "432ee7da116b3b31327d43c5fe7170c4f74e764ee90322736a691a6ed71d97e9"], ["favicon-16.png", "c03be3254bf09c32d1800d89baa37b5d1b1cee2afb1b7f5b7767c49a7d94548c"], ["LICENSES.txt", "2dc7788f48a10d31a38f8135de194cf4c4af31eb03783ba71b94f7fcb82e5602"], ["about.html", "7479e69756559c9bb5eb386abde870d16188672a2507bc93f6dada46e3953b2a"], ["about/crew.webp", "3fc7323a9776093c8463fee2f4a85601305bc00104cbf3d2844b0aedaa17e8af"], ["about/home.webp", "c391f8d5d752ee719f3536e24227822a99261cb8e0cdf09fcaf108fffa6a7220"], ["about/podium.webp", "99f942511ffd813ca91a6659c5b9db337ee3cdcd9711cfe169e74cb8543e5b61"], ["about/question.webp", "8ea81f6608cdd47c9ed53314762ba7742f28f9b4204f987d670536948b715457"]];
const SCOPE = new URL('./', self.location).pathname;

async function hex(buf) {
  const d = new Uint8Array(await crypto.subtle.digest('SHA-256', buf));
  return Array.from(d, b => b.toString(16).padStart(2, '0')).join('');
}

self.addEventListener('install', e => e.waitUntil((async () => {
  const c = await caches.open(CACHE);
  try {
    for (const [url, sum] of FILES) {
      // the page is always re-read from the server; versioned files may come from the HTTP cache once revalidated
      const r = await fetch(new Request(url, { cache: 'no-cache' }));  // revalidated: an unchanged file comes back as a 304, not a second download
      if (!r.ok) throw new Error(url + ': HTTP ' + r.status);
      const body = await r.clone().arrayBuffer();
      if (url === './') {
        if (!new TextDecoder().decode(body).includes('window.PN_VERSION="' + VER + '"')) throw new Error('the page is not build ' + VER);
      } else if (sum && await hex(body) !== sum) throw new Error(url + ' is not the file of build ' + VER);
      await c.put(url, r);
    }
  } catch (err) {
    await caches.delete(CACHE);
    throw err;
  }
  await self.skipWaiting();
})()));

self.addEventListener('activate', e => e.waitUntil((async () => {
  for (const k of await caches.keys()) if (k.startsWith('pn-') && k !== CACHE) await caches.delete(k);
  await self.clients.claim();
})()));

/* a navigation asking for another build (?v=): the network, but never a long wait. After 3 s, or on a failure, this build's page
   from the cache answers instead (it then offers Update itself if a newer build is out) */
function netFirst(url) {
  const cached = () => caches.match('./', { cacheName: CACHE });
  return new Promise(res => {
    let done = false;
    const fin = x => { if (!done && x) { done = true; clearTimeout(t); res(x) } };
    const t = setTimeout(() => cached().then(fin), 3000);
    fetch(url, { cache: 'reload' }).then(fin, () => cached().then(x => fin(x || Response.error())));
  });
}

self.addEventListener('fetch', e => {
  const r = e.request;
  if (r.method !== 'GET') return;
  const u = new URL(r.url);
  if (u.origin !== self.location.origin || u.pathname.endsWith('/version.json') || u.pathname.endsWith('/sw.js')) return;
  if (r.mode === 'navigate') {
    const rel = u.pathname.startsWith(SCOPE) ? u.pathname.slice(SCOPE.length) : '';
    if (rel === 'about.html' || rel === 'LICENSES.txt') {  // the landing page and the credits open offline too
      e.respondWith(caches.match(rel, { cacheName: CACHE }).then(x => x || fetch(r)));
      return;
    }
    if (u.pathname !== SCOPE && u.pathname !== SCOPE + 'index.html') return;
    const want = u.searchParams.get('v');
    if (want && want !== VER) {
      e.respondWith(netFirst(r.url));
      return;
    }
    e.respondWith(caches.match('./', { cacheName: CACHE }).then(x => x || fetch(r)));
    return;
  }
  e.respondWith(caches.match(r, { cacheName: CACHE }).then(x => x || fetch(r)));
});
