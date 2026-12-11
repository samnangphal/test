MY DESK 1 · Aurora Glass Pro
============================
Built new from zero. It uses the same server, MT5 and data files as your current My Desk.

Run it
1. Unzip this folder, for example to D:\AI\MyDesk\MyDesk1
2. Open MT5 and log in.
3. Double-click START.bat (or run: py -3.12 server.py in this folder).
4. Open http://localhost:8001 in your browser.
   Phone on the same Wi-Fi: use START_PHONE.bat and the address it prints.

What is in it
- Glass look with a dark side menu. Light and Dark mode.
- Dashboard: morning brief, balance, equity, open profit, win rate, live chart with
  sessions, Quick trade (hold the button to place), watchlist, "Waiting for you", today.
- Press Ctrl+K (Cmd+K on Mac) anywhere to search symbols, pages and actions.
- The bell opens your notifications and the waiting list.

Every desk has the same pages: Chart, Market, Journal, Alerts, Community, Plans,
Accounts, Profile, plus the Admin page (members and sign-ups) for the admin.
Each customer's MT5 accounts stay private to that customer.

Keep your old data (optional)
Copy these from your old MyDesk folder into this folder BEFORE the first start:
  users.json      (logins)
  payments.json   (orders and plans)
  receipts        (folder with payment pictures)
  config.json     (Telegram, alerts, prices, settings)
Without them, My Desk 1 starts fresh with the admin account admin / admin168.
Change that password straight away in Profile.

Running more than one My Desk
- My Desk 1 uses port 8001, its own login cookie and its own MT5 worker ports (8901+),
  so it can run next to your other copies.
- Connect Telegram in only ONE copy at a time. Two copies using the same bot take
  each other's messages.
- Customers' MT5 accounts (accounts.json) belong to one copy. Do not run two copies
  with the same accounts.json at the same time.

UPDATE 2 - trade editing and market analysis alerts
- Chart: drag the SL, TP, pending-order and alert lines (the = handle) to move them, then press Save.
  On a phone: tap the line first, then drag it. Tap a trade line to open Manage.
- Manage (Positions table / dashboard): change stop loss and take profit with + / - and quick
  buttons, or close part of the lots (25 / 50 / 75 % or type lots). Pending orders: Edit price, SL, TP.
- Market: Scalping (15m) and Swing (4H) plans with Entry, Stop, TP1, TP2, news warning,
  Add lines to chart, Send to Telegram and an analyst note.
- Alerts > Telegram: market analysis alerts (symbols, timeframes, EMA / RSI / support-resistance,
  touch and break), signal log, and Set up (connect payment group and signal channel).


UPDATE 3 - INDICATORS PAGE
1. Replace index.html only.
2. New menu item: Indicators (also on the chart toolbar, and in More on phone).
3. 14 indicators: EMA, S/R, RSI, SMA, Bollinger, Donchian, Supertrend, Prev day H/L, Pivots, Sessions, Order Block, MACD, Stochastic, ATR.
4. Search, favorites, inputs, Pine Script editor (basic v5). Saved in your browser.
