FROM node:24-bookworm-slim AS build
WORKDIR /app
COPY apps/dashboard/package.json apps/dashboard/package-lock.json ./
RUN npm ci
COPY apps/dashboard/index.html apps/dashboard/support-docs.mjs ./
COPY apps/dashboard/src ./src
COPY apps/dashboard/public ./public
COPY design /design
COPY engine/docs /contracts
ARG VITE_TERMS_URL
ARG VITE_PRIVACY_URL
ENV PGDERIVE_SQL_DOCS_DIR=/contracts
RUN npm test && npm run build

FROM nginx:alpine
COPY apps/dashboard/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
