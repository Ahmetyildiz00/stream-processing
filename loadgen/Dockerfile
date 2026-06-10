FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

# Default entrypoint is python; the Makefile passes the script + args.
ENTRYPOINT ["python", "-u"]
CMD ["producer.py", "--count", "100", "--duplicates", "30"]
