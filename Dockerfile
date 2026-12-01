FROM --platform=$BUILDPLATFORM golang:1.26.11-trixie@sha256:9d04cecbc3a5e9781700b86e19d52cb120f13a4bd201f5efb35de29e4c25ba1d AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH VERSION=dev
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-X main.version=$VERSION" -o /out/temporal-dlq-redriver ./cmd/temporal-dlq-redriver
RUN scripts/notices.sh > /out/THIRD_PARTY_NOTICES

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY LICENSE /
COPY --from=build /out/ /
ENTRYPOINT ["/temporal-dlq-redriver"]
