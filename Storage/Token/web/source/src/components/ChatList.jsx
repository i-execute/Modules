import React, { useState } from 'react';
import Avatar from './Avatar';

function SearchIcon() {
  return (
    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
      <circle cx="11" cy="11" r="7" />
      <path d="m20 20-3.5-3.5" />
    </svg>
  );
}

function EmptyIcon() {
  return (
    <svg width="42" height="42" viewBox="0 0 24 24" fill="none" stroke="var(--muted)" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
      <path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z" />
    </svg>
  );
}

const STATUS_TEXT = {
  active: 'токен активен',
  dead: 'токен отозван',
  unknown: 'проверка токена...',
};

export default function ChatList({ bot, chats, activeChatId, tokenStatus, onSelectChat }) {
  const [query, setQuery] = useState('');

  const filtered = (chats || []).filter((c) => {
    const q = query.toLowerCase();
    const nameMatch = (c.name || '').toLowerCase().includes(q);
    const userMatch = (c.username || '').toLowerCase().includes(q);
    const lastMatch = (c.last || '').toLowerCase().includes(q);
    return nameMatch || userMatch || lastMatch;
  });

  const dotClass = tokenStatus === 'active' ? 'ok' : tokenStatus === 'dead' ? 'dead' : 'unknown';

  return (
    <>
      <div className="side-header">
        <Avatar entity={bot} size={44} fontSize={17} />
        <div className="meta">
          <div className="title">{bot?.name || 'Telegram Bot'}</div>
          <div className="subtitle">
            <span className={`status-dot ${dotClass}`} />
            <span>
              {bot?.username ? `@${bot.username}` : 'бот'} · {chats?.length || 0} диалогов · {STATUS_TEXT[tokenStatus] || ''}
            </span>
          </div>
        </div>
      </div>

      <div className="search-wrap">
        <div className="search-box">
          <SearchIcon />
          <input
            type="search"
            placeholder="Поиск по диалогам..."
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </div>
      </div>

      <div className="chat-list">
        {filtered.length === 0 ? (
          <div className="list-empty">
            <EmptyIcon />
            <span>Диалоги не найдены</span>
          </div>
        ) : (
          filtered.map((c) => {
            const isActive = String(c.id) === String(activeChatId);
            return (
              <div
                key={c.id}
                onClick={() => onSelectChat(c.id)}
                className={isActive ? 'chat-row active' : 'chat-row'}
              >
                <Avatar entity={c} size={46} fontSize={16} />
                <div className="meta">
                  <div className="top">
                    <span className="name">{c.name || `Chat ${c.id}`}</span>
                    <span className="time">{c.date ? c.date.slice(11, 16) : ''}</span>
                  </div>
                  <div className="bottom">
                    <span className="last">{c.last || (c.username ? `@${c.username}` : '')}</span>
                    {c.count > 0 && <span className="count">{c.count}</span>}
                  </div>
                </div>
              </div>
            );
          })
        )}
      </div>
    </>
  );
}
