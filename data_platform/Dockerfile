FROM mageai/mageai:0.9.81-python3.12

# Install pinned Python dependencies
COPY requirements.txt /home/src/requirements.txt
RUN pip install --no-cache-dir -r /home/src/requirements.txt

WORKDIR /home/src
EXPOSE 6789
