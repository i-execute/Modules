import React, { useState, useEffect, useCallback } from 'react';
import ChatList from './components/ChatList';
import ChatView from './components/ChatView';
import ProfileModal from './components/ProfileModal';

function getTelegramUser() {
  try {
    if (window.Telegram?.WebApp?.initDataUnsafe?.user) {
      return window.Telegram.WebApp.initDataUnsafe.user;
    }
    const raw = window.Telegram?.WebApp?.initData;
    if (raw) {
      const params = new URLSearchParams(raw);
      const userStr = params.get('user');
      if (userStr) {
        return JSON.parse(userStr);
      }
    }
  } catch (e) {}
  return null;
}

function decryptPayload(encoded, key) {
  try {
    const raw = atob(encoded);
    const keyBytes = new TextEncoder().encode(String(key));
    const out = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) {
      out[i] = raw.charCodeAt(i) ^ keyBytes[i % keyBytes.length];
    }
    const jsonStr = new TextDecoder().decode(out);
    return JSON.parse(jsonStr);
  } catch (e) {
    return null;
  }
}

function serverlessCall(name, input) {
  return new Promise((resolve, reject) => {
    const srv = window.Telegram?.WebApp?.Serverless;
    if (!srv || typeof srv.call !== 'function') {
      reject(new Error('serverless api unavailable'));
      return;
    }
    let settled = false;
    const done = (err, res) => {
      if (settled) return;
      settled = true;
      if (err) reject(err); else resolve(res);
    };
    try {
      const maybePromise = srv.call(name, input || {}, (res, err) => done(err || null, res));
      if (maybePromise && typeof maybePromise.then === 'function') {
        maybePromise.then((res) => done(null, res), (err) => done(err));
      }
    } catch (e) {
      done(e);
    }
    setTimeout(() => done(new Error('serverless timeout')), 15000);
  });
}

function LockIcon() {
  return (
    <svg width="46" height="46" viewBox="0 0 24 24" fill="none" stroke="var(--primary)" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
      <rect x="4" y="10" width="16" height="11" rx="2.5" />
      <path d="M8 10V7a4 4 0 0 1 8 0v3" />
      <circle cx="12" cy="15.5" r="1.4" fill="var(--primary)" stroke="none" />
    </svg>
  );
}

export default function App() {
  const [data, setData] = useState(null);
  const [botId, setBotId] = useState('');
  const [tokenStatus, setTokenStatus] = useState('unknown');
  const [activeChatId, setActiveChatId] = useState(null);
  const [profileChat, setProfileChat] = useState(null);
  const [isMobile, setIsMobile] = useState(window.innerWidth < 768);
  const [accessState, setAccessState] = useState('checking');
  const [denialReason, setDenialReason] = useState('');
  const [dumpsList, setDumpsList] = useState(null);
  const [toast, setToast] = useState(null);

  useEffect(() => {
    if (window.Telegram?.WebApp) {
      try {
        window.Telegram.WebApp.ready();
        window.Telegram.WebApp.expand();
      } catch (e) {}
    }
    const handleResize = () => setIsMobile(window.innerWidth < 768);
    window.addEventListener('resize', handleResize);
    return () => window.removeEventListener('resize', handleResize);
  }, []);

  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast(null), 3500);
    return () => clearTimeout(t);
  }, [toast]);

  const pingToken = useCallback(async (bid) => {
    if (!bid) return;
    try {
      const res = await serverlessCall(`b${bid}`, { action: 'ping' });
      setTokenStatus(res && res.status === 'active' ? 'active' : 'dead');
    } catch (e) {
      setTokenStatus('unknown');
    }
  }, []);

  const sendMessage = useCallback(async (chatId, text) => {
    const res = await serverlessCall(`b${botId}`, { action: 'send', chat_id: chatId, text });
    return res;
  }, [botId]);

  const resolveBotData = async () => {
    const tgUser = getTelegramUser();

    const pathParts = window.location.pathname.split('/').filter(Boolean);
    const startParam = window.Telegram?.WebApp?.initDataUnsafe?.start_param || '';
    const dumpsIdx = pathParts.indexOf('dumps');
    const bid = window.DUMP_BOT_ID || startParam
      || (dumpsIdx >= 0 && pathParts[dumpsIdx + 1] ? pathParts[dumpsIdx + 1] : '')
      || (pathParts.length > 0 && pathParts[0] !== 'Token' && pathParts[0] !== 'health' ? pathParts[0] : '');
    const ownerId = window.DUMP_OWNER_ID || null;
    setBotId(String(bid || ''));

    if (!bid && !window.ENCRYPTED_DUMP && !window.DUMP_PAYLOAD) {
      const tgUser0 = getTelegramUser();
      if (tgUser0?.id) {
        try {
          const res = await serverlessCall('dumps', {});
          setDumpsList(res?.dumps || []);
          setAccessState('list');
          return;
        } catch (e) {}
      }
    }

    let visibility = window.DUMP_VISIBILITY || null;
    let encrypted = typeof window.ENCRYPTED_DUMP === 'string' ? window.ENCRYPTED_DUMP : null;
    let payload = null;

    if (window.DUMP_PAYLOAD && typeof window.DUMP_PAYLOAD === 'object') {
      payload = window.DUMP_PAYLOAD;
      visibility = visibility || 'public';
    }

    if (!encrypted && !payload) {
      const candidates = bid
        ? [
            'data.json',
            `dumps/${bid}/data.json`,
            `/Token/dumps/${bid}/data.json`,
            `Token/dumps/${bid}/data.json`,
            `/${bid}/data.json`,
            `${bid}/data.json`,
          ]
        : ['data.json'];
      let fetched = null;
      for (const url of candidates) {
        try {
          const res = await fetch(url, { cache: 'no-store' });
          if (res.ok) {
            const text = await res.text();
            if (text.trim().startsWith('{')) {
              fetched = JSON.parse(text);
              break;
            }
          }
        } catch (e) {}
      }
      if (fetched) {
        visibility = fetched.visibility || (fetched.encrypted ? 'private' : 'public');
        if (fetched.encrypted) encrypted = fetched.encrypted;
        payload = fetched.payload || (fetched.chats ? fetched : null);
      }
    }

    if (!visibility) {
      visibility = encrypted ? 'private' : 'public';
    }

    if (visibility === 'public') {
      if (payload && payload.chats) {
        setData(payload);
        setAccessState('granted');
        pingToken(String(bid || payload.bot?.id || ''));
      } else {
        setAccessState('denied');
        setDenialReason('Архив диалогов не найден или повреждён.');
      }
      return;
    }

    if (!encrypted) {
      setAccessState('denied');
      setDenialReason('Архив диалогов не найден.');
      return;
    }

    if (!tgUser?.id) {
      setAccessState('denied');
      setDenialReason('Приватный дамп открывается только внутри Telegram Mini App — запросите ссылку у владельца.');
      return;
    }

    const dec = decryptPayload(encrypted, tgUser.id);
    const ownerMatch = dec && String(dec.owner_id ?? ownerId ?? tgUser.id) === String(tgUser.id);

    if (!ownerMatch) {
      setAccessState('denied');
      setDenialReason(`Этот дамп принадлежит другому пользователю. Ваш ID (${tgUser.id}) не является владельцем.`);
      return;
    }

    setData(dec);
    setAccessState('granted');
    pingToken(String(bid || dec.bot?.id || ''));
  };

  useEffect(() => {
    resolveBotData();
  }, []);

  if (accessState === 'checking') {
    return (
      <div className="center-screen">
        <div className="center-card">
          <div className="loader-ring" />
          <p>Проверка доступа Telegram Mini App...</p>
        </div>
      </div>
    );
  }

  if (accessState === 'list') {
    return (
      <div className="center-screen">
        <div className="center-card">
          <h2>Ваши дампы</h2>
          {(!dumpsList || dumpsList.length === 0) ? (
            <p>Дампов пока нет — добавьте бота через модуль Token.</p>
          ) : (
            <div className="dump-list">
              {dumpsList.map((d) => (
                <a key={d.bot_id} className="dump-row" href={`/Token/dumps/${d.bot_id}/`}>
                  <span className="dump-name">{d.name}{d.username ? ` @${d.username}` : ''}</span>
                  <span className="dump-meta">{d.chats} чатов · {d.messages} сообщ.</span>
                </a>
              ))}
            </div>
          )}
        </div>
      </div>
    );
  }

  if (accessState === 'denied') {
    return (
      <div className="center-screen">
        <div className="center-card">
          <LockIcon />
          <h2>Доступ ограничен</h2>
          <p>{denialReason || 'Этот дамп сообщений строго приватный и доступен исключительно его владельцу.'}</p>
          <div className="id-chip">
            Ваш Telegram ID: <b>{getTelegramUser()?.id || 'Не в Telegram Mini App'}</b>
          </div>
        </div>
      </div>
    );
  }

  const activeChat = (data?.chats || []).find((c) => String(c.id) === String(activeChatId));
  const activeMessages = (data?.messages && activeChatId) ? (data.messages[String(activeChatId)] || []) : [];

  return (
    <div className="app-shell">
      {(!isMobile || !activeChatId) && (
        <div className={isMobile ? 'sidebar full' : 'sidebar'}>
          <ChatList
            bot={data?.bot}
            chats={data?.chats || []}
            activeChatId={activeChatId}
            tokenStatus={tokenStatus}
            onSelectChat={(id) => setActiveChatId(id)}
          />
        </div>
      )}

      {(!isMobile || activeChatId) && (
        <ChatView
          chat={activeChat}
          messages={activeMessages}
          tokenStatus={tokenStatus}
          onSend={sendMessage}
          onToast={setToast}
          onBack={isMobile ? () => setActiveChatId(null) : null}
          onOpenProfile={(c) => setProfileChat(c)}
        />
      )}

      {profileChat && (
        <ProfileModal
          chat={profileChat}
          onClose={() => setProfileChat(null)}
        />
      )}

      {toast && <div className={`toast ${toast.kind || ''}`}>{toast.text}</div>}
    </div>
  );
}
