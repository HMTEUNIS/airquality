# Security Guidelines

This document outlines security best practices for this project.

## 🔐 Secrets Management

### Never Commit:
- API keys
- Database passwords
- Supabase credentials
- Any `.env` files
- Connection strings with credentials

### ✅ Safe to Commit:
- `.env.example` files (templates only)
- Configuration files without secrets
- Code that reads from environment variables

## 🔑 Required Secrets

### Airflow Variables
Set via CLI or UI:
```bash
airflow variables set airnow_api_key "YOUR_KEY"
```

### Airflow Connections
Configure via UI: Admin → Connections
- `airflow_db` - Local PostgreSQL
- `supabase_db` - Supabase database

### Environment Variables
- Root `.env` - PostgreSQL and Airflow credentials
- `frontend/.env` - Supabase client credentials

## 🛡️ Security Checklist

Before pushing to GitHub:

- [ ] No API keys in code
- [ ] No passwords in code
- [ ] `.env` files in `.gitignore`
- [ ] All secrets use environment variables or Airflow Variables
- [ ] `.env.example` files are templates only (no real values)
- [ ] Docker compose uses env vars, not hardcoded values
- [ ] Frontend requires env vars (no hardcoded fallbacks)

## 🔍 How to Verify

```bash
# Search for potential secrets
grep -r "API_KEY\|PASSWORD\|SECRET" --include="*.py" --include="*.js" --include="*.jsx" --include="*.yaml" --include="*.yml" dags/ frontend/ docker-compose.yaml

# Should only show:
# - Variable.get() calls (safe)
# - import.meta.env references (safe)
# - ${VAR} references (safe)
# - Example/template files (safe)
```

## 🚨 If You Accidentally Commit Secrets

1. **Immediately rotate/revoke** the exposed credentials
2. Remove from git history:
   ```bash
   git filter-branch --force --index-filter \
     "git rm --cached --ignore-unmatch path/to/file" \
     --prune-empty --tag-name-filter cat -- --all
   ```
3. Force push (⚠️ coordinate with team first)
4. Consider using GitHub's secret scanning alerts

## 📚 Resources

- [Airflow Variables Documentation](https://airflow.apache.org/docs/apache-airflow/stable/howto/variable.html)
- [Airflow Connections Documentation](https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html)
- [Supabase Security Best Practices](https://supabase.com/docs/guides/platform/security)

