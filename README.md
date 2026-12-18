# QSkip Mobile App (Complete Project)

Original **Deep Teal & Warm Amber** mobile-first Progressive Web App (PWA) with an animated **3x3 Sliding Puzzle Square** splash loader, **Resend Email OTP**, **Cashfree Payments**, **PostgreSQL**, **Upstash Redis**, and **WebSockets**.

## Run Locally
1. Apply `backend/schema.sql` and `backend/schema_v3.sql` in PostgreSQL.
2. In `backend/`, copy `.env.example` to `.env` and fill in your Postgres, Upstash (`rediss://`), Resend, and Cashfree Sandbox keys.
3. Run:
   ```powershell
   cd backend
   npm install
   npm start
   ```
4. Open `frontend/index.html` with VS Code **Go Live** (or deploy `frontend/` to Vercel and open on your phone to **Add to Home Screen** as a native app!).
