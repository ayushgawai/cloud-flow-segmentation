FROM golang:1.25-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM alpine:3.22
RUN apk add --no-cache postgresql-client ca-certificates
COPY --from=build /out/ /usr/local/bin/
USER 65532:65532
CMD ["ingest"]
