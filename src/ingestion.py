
#Blob = Binary Large Object
#Google Cloud Storage'da her dosya/object bir "blob" olarak adlandırılır.

from google.cloud import storage
import os

client = storage.Client(project="brazilianecommerce")
bucket_name = "brazilianecommerce"

blobs = list(client.list_blobs(bucket_name))

os.makedirs("data/raw", exist_ok=True)

for blob in blobs:
    print(f"File: {blob.name}, Size: {blob.size} bytes")
    local_path = os.path.join("data", "raw", blob.name)

    try:
        blob.download_to_filename(local_path)
        print(f"Downloaded: {blob.name}")
    except Exception as e:
        print(f"Error downloading {blob.name}: {e}")

print("Downloaded all files")