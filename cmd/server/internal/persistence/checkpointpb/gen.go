package checkpointpb

//go:generate bash -c "../../../../../hack/protoc.sh --plugin=protoc-gen-go=$(go tool -n protoc-gen-go) --go_out=. --go_opt=paths=source_relative -I. -I../../../../.. -I../../../../../third_party/googleapis checkpoint.proto"
