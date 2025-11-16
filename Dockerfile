FROM quay.io/astronomer/astro-runtime:12.1.1

# Install system dependencies
USER root
RUN apt-get update && apt-get install -y \
    git \
    && rm -rf /var/lib/apt/lists/*

# Switch back to astro user
USER astro

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt