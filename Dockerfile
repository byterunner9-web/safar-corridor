FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Condense runs this image as a deployed transform; topics and broker
# credentials arrive through the transform ENVs set in the workspace.
CMD ["python", "-u", "main.py"]
