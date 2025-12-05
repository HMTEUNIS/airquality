# Los Angeles Air Quality Data Pipeline

A complete data pipeline for fetching, processing, and visualizing air quality data for Greater Los Angeles using Apache Airflow, PostgreSQL, Supabase, and React.

## 🏗️ Architecture

- **Backend**: Apache Airflow 3.x with PostgreSQL
- **Data Source**: AirNow API (air quality forecasts)
- **Database**: Local PostgreSQL + Supabase (cloud sync)
- **Frontend**: React + Vite with Supabase client

## 📋 Prerequisites

- Docker & Docker Compose
- Node.js 18+ (for frontend development)
- AirNow API key ([Get one here](https://www.airnow.gov/airnow-api/))
- Supabase account and project

## 🚀 Quick Start

### 1. Clone and Setup

```bash
git clone <your-repo-url>
cd purpleairflow
```

### 2. Configure Environment Variables

#### Root Directory (for Docker/Airflow)

Copy the example file and edit:
```bash
cp env.example .env
```

Edit `.env` with your credentials:
```env
POSTGRES_USER=airflow
POSTGRES_PASSWORD=your_secure_password
POSTGRES_DB=airflow
AIRFLOW_WWW_USER_USERNAME=airflow
AIRFLOW_WWW_USER_PASSWORD=your_secure_password
AIRFLOW_UID=50000
```

#### Frontend Directory

```bash
cd frontend
cp env.example .env
```

Edit `frontend/.env`:
```env
VITE_SUPABASE_URL=https://your-project.supabase.co
VITE_SUPABASE_ANON_KEY=your_supabase_anon_key
```

### 3. Start Airflow Services

```bash
docker-compose up -d
```

Wait for services to initialize (~2 minutes), then access:
- **Airflow UI**: http://localhost:8080
- **Default login**: `airflow` / `airflow` (or your configured password)

### 4. Configure Airflow

#### Set AirNow API Key

```bash
docker-compose exec airflow-apiserver airflow variables set airnow_api_key "YOUR_AIRNOW_API_KEY"
```

#### Configure Supabase Connection

1. Go to Airflow UI → **Admin** → **Connections**
2. Click **+** to add new connection
3. Configure:
   - **Connection Id**: `supabase_db`
   - **Connection Type**: `Postgres`
   - **Host**: `db.xxxxxxxxxxxxx.supabase.co` (from Supabase settings)
   - **Schema**: `postgres`
   - **Login**: `postgres`
   - **Password**: Your Supabase database password
   - **Port**: `5432`
   - **Extra**: `{"sslmode": "require"}`

#### Configure Local Database Connection

The `airflow_db` connection should already exist (points to local PostgreSQL). If not:

1. Airflow UI → **Admin** → **Connections**
2. Add connection:
   - **Connection Id**: `airflow_db`
   - **Connection Type**: `Postgres`
   - **Host**: `postgres`
   - **Schema**: `airflow` (or your POSTGRES_DB value)
   - **Login**: `airflow` (or your POSTGRES_USER)
   - **Password**: Your POSTGRES_PASSWORD
   - **Port**: `5432`

### 5. Enable IPv6 (Required for Supabase Free Plan)

Supabase Free Plan requires IPv6 connectivity. Install Cloudflare WARP:

```bash
bash install_warp.sh
```

Or manually:
```bash
# Add Cloudflare repository
curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | sudo gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg
echo "deb [arch=amd64 signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ $(lsb_release -cs) main" | sudo tee /etc/apt/sources.list.d/cloudflare-client.list

# Install and connect
sudo apt-get update && sudo apt-get install -y cloudflare-warp
warp-cli registration new
warp-cli connect
```

### 6. Start Frontend (Development)

```bash
cd frontend
npm install
npm run dev
```

Frontend will be available at http://localhost:5173

### 7. Trigger the Pipeline

In Airflow UI:
1. Find `air_quality_pipeline` DAG
2. Toggle it **ON** (unpause)
3. Click **Trigger DAG** (play button)

Or via CLI:
```bash
docker-compose exec airflow-apiserver airflow dags trigger air_quality_pipeline
```

## 📊 Pipeline Overview

The DAG performs these tasks in sequence:

1. **create_tables** - Creates PostgreSQL tables for zip codes and air quality data
2. **initialize_zip_code_mapping** - Populates ~100 Greater LA zip codes with coordinates
3. **fetch_and_store_air_quality** - Fetches air quality data for yesterday and 4 days ago (~200 API calls)
4. **calculate_3day_averages_and_scores** - Calculates average AQI and assigns scores (1-4)
5. **sync_zip_codes_to_supabase** - Syncs results to Supabase for frontend access

## 🔒 Security Notes

- ✅ All API keys stored in Airflow Variables (not in code)
- ✅ Database credentials via environment variables
- ✅ Supabase credentials via Airflow Connections
- ✅ `.env` files excluded from git (see `.gitignore`)
- ✅ No hardcoded secrets in repository

## 📁 Project Structure

```
purpleairflow/
├── dags/
│   └── air_quality_pipeline.py    # Main Airflow DAG
├── frontend/                        # React frontend
│   ├── src/
│   │   ├── components/            # React components
│   │   └── lib/
│   │       └── supabase.js        # Supabase client
│   └── env.example                 # Frontend env template
├── config/                         # Airflow config
├── logs/                            # Airflow logs (gitignored)
├── plugins/                        # Airflow plugins
├── docker-compose.yaml             # Docker services
├── env.example                     # Root env template
├── .gitignore                      # Git ignore rules
└── README.md                       # This file
```

## 🛠️ Development

### Running Tests

```bash
# Test DAG syntax
docker-compose exec airflow-apiserver airflow dags list

# Test specific task
docker-compose exec airflow-apiserver airflow tasks test air_quality_pipeline create_tables 2024-01-01
```

### Viewing Logs

```bash
# Airflow logs
docker-compose logs airflow-scheduler
docker-compose logs airflow-worker

# Specific task logs via UI: DAG → Task → Logs
```

### Stopping Services

```bash
docker-compose down
```

To remove volumes (deletes all data):
```bash
docker-compose down -v
```

## 📝 API Rate Limits

- **AirNow API**: 500 requests/hour
- **Current usage**: ~200 requests per run (2 days × ~100 zip codes)
- **Rate limiting**: 8 seconds between requests (ensures <500/hour)

## 🐛 Troubleshooting

### "Connection refused" to Supabase
- Ensure Cloudflare WARP is installed and connected
- Verify IPv6 connectivity: `ping6 google.com`
- Check Supabase connection in Airflow UI

### "airnow_api_key not found"
- Set the variable: `airflow variables set airnow_api_key "YOUR_KEY"`

### Frontend shows "Missing Supabase environment variables"
- Create `frontend/.env` from `frontend/env.example`
- Restart dev server after creating `.env`

### DAG not appearing in UI
- Check DAG syntax: `airflow dags list`
- Check logs: `docker-compose logs airflow-dag-processor`

## 📄 License

MIT

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Ensure no secrets are committed
5. Submit a pull request

## 📧 Support

For issues or questions, please open an issue on GitHub.
