# Variante « production » : le code dans l'image (les données restent sur un stockage partagé).
#   docker build -t mon-etl:1.0 -f k8s/Dockerfile .
# puis image=mon-etl:1.0 et local:///opt/app/etl.py dans les manifests.
FROM spark:3.5.3-scala2.12-java17-python3-ubuntu
COPY app/ /opt/app/
