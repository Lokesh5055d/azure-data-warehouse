#!/bin/bash

# Azure Data Warehouse Deployment Script
set -e

REPO_NAME="azure-data-warehouse"
REPO_DESCRIPTION="Enterprise data warehouse solution built on Azure Synapse Analytics with dimensional modeling"

echo "🏢 Deploying $REPO_NAME to GitHub..."

# Initialize git repository
git init
git add .
git commit -m "Initial commit: Azure Data Warehouse & Analytics

- Enterprise data warehouse with Azure Synapse Analytics
- Dimensional modeling with star schema
- Automated ETL processes with incremental loading
- Advanced analytics and Power BI integration
- Row-level and column-level security
- Performance optimization with columnstore indexes"

# Create GitHub repository
gh repo create $REPO_NAME --public --description "$REPO_DESCRIPTION" --confirm

# Set remote and push
git branch -M main
git remote add origin https://github.com/Lokesh5055d/$REPO_NAME.git
git push -u origin main

echo "✅ Successfully deployed $REPO_NAME to GitHub"
echo "🔗 Repository URL: https://github.com/Lokesh5055d/$REPO_NAME"