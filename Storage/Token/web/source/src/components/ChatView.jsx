import React, { useState, useEffect, useRef } from 'react';
import Avatar from './Avatar';

function renderMarkdownTables(raw) {
  if (!raw || !raw.includes('|')) return raw;
  const regex = /((?:^|\n)\|[^\n]+\|\n\|[-:\s|]+\|\n(?:\|[^\n]+\|\n?)+)/g;
  return raw.replace(regex, (match) => {
    const lines = match.trim().split('\n');
    if (lines.length < 3) return match;
    const headers = lines[0].split('|').slice(1, -1).map((s) => s.trim());
    const rows = lines.slice(2).map((l) => l.split('|').slice(1, -1).map((s) => s.trim()));
    const thead = headers.map((h) => `<th>${h}</th>`).join('');
    const tbody = rows.map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join('')}</tr>`).join('');
    return `<table class="tg-table"><thead><tr>${thead}</tr></thead><tbody>${tbody}</tbody></table>`;
  });
}

function processRichText(msg) {
  const src = msg.html || msg.text || '';
  return renderMarkdownTables(src);
}

function BackIcon() {
  return (
    <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round">
      <path d="M15 18l-6-6 6-6" />
    </svg>
  );
}

function SendIcon() {
  return (
    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <path d="M22 2 11 13" />
      <path d="M22 2 15 22l-4-9-9-4z" />
    </svg>
  );
}

function PaperclipIcon() {
  return (
    <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round">
      <path d="m21.44 11.05-9.19 9.19a6 6 0 0 1-8.49-8.49l8.57-8.57A4 4 0 1 1 18 8.84l-8.59 8.57a2 2 0 0 1-2.83-2.83l8.49-8.48" />
    </svg>
  );
}

function SpinnerIcon() {
  return (
    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round">
      <path d="M21 12a9 9 0 1 1-6.2-8.56" />
    </svg>
  );
}

function ReadIcon() {
  return (
    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <path d="M18 6 7 17l-5-5" />
      <path d="m22 10-7.5 7.5L13 16" />
    </svg>
  );
}

function EmptyChatIcon() {
  return (
    <svg width="54" height="54" viewBox="0 0 24 24" fill="none" stroke="var(--muted)" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round">
      <path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z" />
      <path d="M8 9h8M8 13h5" />
    </svg>
  );
}

function MediaChip({ msg }) {
  return (
    <div className="media-chip">
      <PaperclipIcon />
      <span>{msg.media || 'Вложение'}</span>
    </div>
  );
}

function MessageBubble({ msg, senderName, onSpoiler }) {
  const html = processRichText(msg);
  return (
    <div className={`msg-row ${msg.out ? 'out' : 'in'}`}>
      <div className="bubble">
        {!msg.out && senderName ? <div className="sender" style={{ color: msg.senderColor || 'var(--primary)' }}>{senderName}</div> : null}
        {msg.reply_to ? <div className="reply-quote">Ответ на сообщение #{msg.reply_to}</div> : null}
        {html ? (
          <div
            className="body"
            dangerouslySetInnerHTML={{ __html: html }}
            onClick={onSpoiler}
          />
        ) : null}
        {msg.media ? <MediaChip msg={msg} /> : null}
        <span className="meta">
          {(msg.date || '').slice(11, 16)}
          {msg.out ? <ReadIcon /> : null}
        </span>
      </div>
    </div>
  );
}

export default function ChatView({ chat, messages, tokenStatus, onSend, onToast, onBack, onOpenProfile }) {
  const [text, setText] = useState('');
  const [sending, setSending] = useState(false);
  const [optimistic, setOptimistic] = useState([]);
  const bottomRef = useRef(null);
  const taRef = useRef(null);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'auto' });
  }, [messages, optimistic]);

  useEffect(() => {
    setText('');
    setOptimistic([]);
  }, [chat?.id]);

  const handleSpoiler = (e) => {
    const t = e.target;
    if (t.classList && t.classList.contains('spoiler')) {
      t.classList.add('revealed');
    }
  };

  const autoGrow = () => {
    const el = taRef.current;
    if (!el) return;
    el.style.height = 'auto';
    el.style.height = Math.min(el.scrollHeight, 132) + 'px';
  };

  const doSend = async () => {
    const value = text.trim();
    if (!value || sending || !chat) return;
    setSending(true);
    try {
      const res = await onSend(chat.id, value);
      setText('');
      if (taRef.current) {
        taRef.current.style.height = 'auto';
      }
      setOptimistic((prev) => [
        ...prev,
        {
          out: true,
          text: value,
          date: `T${new Date().toTimeString().slice(0, 5)}`,
          temp: true,
        },
      ]);
      onToast?.({ kind: 'ok', text: `Отправлено${res && res.message_id ? ` (id ${res.message_id})` : ''}` });
    } catch (e) {
      const detail = e && (e.message || e.error || String(e));
      onToast?.({ kind: 'err', text: `Не удалось отправить: ${detail}` });
    } finally {
      setSending(false);
    }
  };

  const handleKeyDown = (e) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      doSend();
    }
  };

  if (!chat) {
    return (
      <div className="chat-area empty">
        <EmptyChatIcon />
        <span>Выберите диалог из списка слева</span>
      </div>
    );
  }

  const all = [...(messages || []), ...optimistic];
  const totalCount = chat.count || all.length;
  const dead = tokenStatus === 'dead';

  return (
    <div className="chat-area">
      <div className="chat-header">
        <div className="left">
          {onBack && (
            <button className="icon-btn" onClick={onBack} aria-label="Назад">
              <BackIcon />
            </button>
          )}
          <Avatar entity={chat} size={40} fontSize={15} />
          <div style={{ minWidth: 0 }}>
            <div className="name">{chat.name || `Chat ${chat.id}`}</div>
            <div className="sub">
              {chat.username ? `@${chat.username} · ` : ''}{totalCount} сообщ.
            </div>
          </div>
        </div>
        {onOpenProfile && (
          <button className="profile-btn" onClick={() => onOpenProfile(chat)}>
            Профиль
          </button>
        )}
      </div>

      <div className="messages">
        {all.length === 0 ? (
          <div className="day-pill">Нет сообщений в дампе</div>
        ) : (
          all.map((m, i) => {
            const prev = all[i - 1];
            const curDay = (m.date || '').slice(0, 10);
            const prevDay = prev ? (prev.date || '').slice(0, 10) : null;
            return (
              <React.Fragment key={m.id || `t${i}`}>
                {curDay && curDay !== prevDay && <div className="day-pill">{curDay}</div>}
                <MessageBubble msg={m} senderName={chat.name || `User ${chat.id}`} onSpoiler={handleSpoiler} />
              </React.Fragment>
            );
          })
        )}
        <div ref={bottomRef} />
      </div>

      {dead && <div className="composer-banner">Токен отозван — отправка недоступна. Сделайте повторный дамп со свежим токеном.</div>}

      <div className="composer">
        <div className="field">
          <textarea
            ref={taRef}
            rows={1}
            placeholder="Сообщение от имени бота..."
            value={text}
            disabled={sending || dead}
            onChange={(e) => { setText(e.target.value); autoGrow(); }}
            onKeyDown={handleKeyDown}
          />
        </div>
        <button
          className={sending ? 'send-btn spin' : 'send-btn'}
          onClick={doSend}
          disabled={sending || dead || !text.trim()}
          aria-label="Отправить"
        >
          {sending ? <SpinnerIcon /> : <SendIcon />}
        </button>
      </div>
    </div>
  );
}
