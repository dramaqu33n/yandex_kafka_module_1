FROM golang:1.25

WORKDIR /app

COPY . .

RUN go build -o app ./single-consumer
RUN chmod +x app

CMD ["./app"]
