# Use the official Airbyte Python connector base image
FROM airbyte/python-connector-base:4.0.2

# Airbyte convention
WORKDIR /airbyte/integration_code

# Copy dependency definitions
COPY pyproject.toml poetry.lock* ./

# Recommended compatibility fixes
RUN pip install --upgrade pip setuptools wheel

# Copy connector code
COPY . .

# Install connector (no Poetry needed inside image)
RUN pip install --no-cache-dir .

# Airbyte expects your custom entrypoint here
ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/main.py"

# Start the custom connector
ENTRYPOINT ["python", "/airbyte/integration_code/main.py"]