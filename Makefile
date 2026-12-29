# LumenKey — служебные цели.
#
# Генерация gRPC-кода для data-service (proto/data.proto → internal/pb/*.pb.go).
# Требования: protoc в PATH + плагины:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
#
# go_opt=module=<module> — префикс go_package ("lumenkey/internal/pb;pb") срезается
# относительно модуля, поэтому файлы ложатся в internal/pb/.

GO_MODULE := lumenkey

.PHONY: proto
proto:
	protoc -I . \
		--go_out=. --go_opt=module=$(GO_MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(GO_MODULE) \
		proto/data.proto
