@echo off
echo === NASA APOD ETL Pipeline Setup ===
echo.

:: Create necessary directories
echo Creating directories...
mkdir dags 2>nul
mkdir data 2>nul
mkdir logs 2>nul

:: Create data directory gitignore for DVC
echo Setting up data directory...
cd data

echo # DVC managed files> .gitignore
echo /apod_data.csv>> .gitignore

:: Initialize Git in data directory for DVC
if not exist ".git" (
    echo Initializing Git in data directory...
    git init
)

:: Initialize DVC
if not exist ".dvc" (
    echo Initializing DVC...
    dvc init

    git add .dvc .dvcignore .gitignore
    git commit -m "Initialize DVC in data directory"
)

cd ..

:: Initialize main git repository
if not exist ".git" (
    echo Initializing main Git repository...
    git init
    git add .
    git commit -m "Initial commit - NASA APOD ETL Pipeline"

    echo.
    echo Don't forget to add your remote repository:
    echo git remote add origin https://github.com/yousufxkhan02/mlops-ass3.git
    echo git push -u origin main
)

echo.
echo === Setup Complete! ===
echo.
echo Next steps:
echo 1. Add your GitHub remote: git remote add origin ^<url^>
echo 2. Start the services: docker-compose up -d
echo 3. Access Airflow UI: http://localhost:8080 (airflow/airflow)
echo 4. Enable and trigger the DAG
echo.
