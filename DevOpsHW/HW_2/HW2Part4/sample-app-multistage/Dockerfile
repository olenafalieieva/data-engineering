# Stage 1: build dependencies in a full image
FROM python:3.14-slim AS builder
RUN pip install --no-cache-dir --prefix=/install networkx dash plotly

# Stage 2: minimal runtime image with only the installed packages and app code
FROM python:3.14-slim
RUN groupadd -r webservice && useradd --no-log-init -r -g webservice webservice
COPY --from=builder /install /usr/local
WORKDIR /app
COPY GraphAnalysis.py obj_dependency_data.csv ./
USER webservice:webservice
EXPOSE 8050
CMD ["python", "GraphAnalysis.py", "obj_dependency_data.csv"]
