FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/ ./cmd/schedd ./cmd/schedctl ./cmd/demoworker

FROM scratch
COPY --from=build /bin/schedd /bin/schedctl /bin/demoworker /bin/
USER 65532:65532
ENTRYPOINT ["/bin/schedd"]
