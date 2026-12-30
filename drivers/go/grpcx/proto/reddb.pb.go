package proto

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)
	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

type Empty struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Empty) Reset() {
	*x = Empty{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Empty) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Empty) ProtoMessage() {}

func (x *Empty) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Empty) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{0}
}

type HealthReply struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	Healthy         bool                   `protobuf:"varint,1,opt,name=healthy,proto3" json:"healthy,omitempty"`
	State           string                 `protobuf:"bytes,2,opt,name=state,proto3" json:"state,omitempty"`
	CheckedAtUnixMs uint64                 `protobuf:"varint,3,opt,name=checked_at_unix_ms,json=checkedAtUnixMs,proto3" json:"checked_at_unix_ms,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *HealthReply) Reset() {
	*x = HealthReply{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HealthReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HealthReply) ProtoMessage() {}

func (x *HealthReply) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HealthReply) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{1}
}

func (x *HealthReply) GetHealthy() bool {
	if x != nil {
		return x.Healthy
	}
	return false
}

func (x *HealthReply) GetState() string {
	if x != nil {
		return x.State
	}
	return ""
}

func (x *HealthReply) GetCheckedAtUnixMs() uint64 {
	if x != nil {
		return x.CheckedAtUnixMs
	}
	return 0
}

type QueryRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Query         string                 `protobuf:"bytes,1,opt,name=query,proto3" json:"query,omitempty"`
	EntityTypes   []string               `protobuf:"bytes,2,rep,name=entity_types,json=entityTypes,proto3" json:"entity_types,omitempty"`
	Capabilities  []string               `protobuf:"bytes,3,rep,name=capabilities,proto3" json:"capabilities,omitempty"`
	Params        []*QueryValue          `protobuf:"bytes,4,rep,name=params,proto3" json:"params,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryRequest) Reset() {
	*x = QueryRequest{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[2]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryRequest) ProtoMessage() {}

func (x *QueryRequest) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[2]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueryRequest) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{2}
}

func (x *QueryRequest) GetQuery() string {
	if x != nil {
		return x.Query
	}
	return ""
}

func (x *QueryRequest) GetEntityTypes() []string {
	if x != nil {
		return x.EntityTypes
	}
	return nil
}

func (x *QueryRequest) GetCapabilities() []string {
	if x != nil {
		return x.Capabilities
	}
	return nil
}

func (x *QueryRequest) GetParams() []*QueryValue {
	if x != nil {
		return x.Params
	}
	return nil
}

type QueryValue struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Kind          isQueryValue_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryValue) Reset() {
	*x = QueryValue{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[3]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryValue) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryValue) ProtoMessage() {}

func (x *QueryValue) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[3]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueryValue) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{3}
}

func (x *QueryValue) GetKind() isQueryValue_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *QueryValue) GetNullValue() *QueryNull {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_NullValue); ok {
			return x.NullValue
		}
	}
	return nil
}

func (x *QueryValue) GetBoolValue() bool {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_BoolValue); ok {
			return x.BoolValue
		}
	}
	return false
}

func (x *QueryValue) GetIntValue() int64 {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_IntValue); ok {
			return x.IntValue
		}
	}
	return 0
}

func (x *QueryValue) GetFloatValue() float64 {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_FloatValue); ok {
			return x.FloatValue
		}
	}
	return 0
}

func (x *QueryValue) GetTextValue() string {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_TextValue); ok {
			return x.TextValue
		}
	}
	return ""
}

func (x *QueryValue) GetBytesValue() []byte {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_BytesValue); ok {
			return x.BytesValue
		}
	}
	return nil
}

func (x *QueryValue) GetVectorValue() *QueryVector {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_VectorValue); ok {
			return x.VectorValue
		}
	}
	return nil
}

func (x *QueryValue) GetJsonValue() string {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_JsonValue); ok {
			return x.JsonValue
		}
	}
	return ""
}

func (x *QueryValue) GetTimestampValue() int64 {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_TimestampValue); ok {
			return x.TimestampValue
		}
	}
	return 0
}

func (x *QueryValue) GetUuidValue() []byte {
	if x != nil {
		if x, ok := x.Kind.(*QueryValue_UuidValue); ok {
			return x.UuidValue
		}
	}
	return nil
}

type isQueryValue_Kind interface {
	isQueryValue_Kind()
}

type QueryValue_NullValue struct {
	NullValue *QueryNull `protobuf:"bytes,1,opt,name=null_value,json=nullValue,proto3,oneof"`
}

type QueryValue_BoolValue struct {
	BoolValue bool `protobuf:"varint,2,opt,name=bool_value,json=boolValue,proto3,oneof"`
}

type QueryValue_IntValue struct {
	IntValue int64 `protobuf:"varint,3,opt,name=int_value,json=intValue,proto3,oneof"`
}

type QueryValue_FloatValue struct {
	FloatValue float64 `protobuf:"fixed64,4,opt,name=float_value,json=floatValue,proto3,oneof"`
}

type QueryValue_TextValue struct {
	TextValue string `protobuf:"bytes,5,opt,name=text_value,json=textValue,proto3,oneof"`
}

type QueryValue_BytesValue struct {
	BytesValue []byte `protobuf:"bytes,6,opt,name=bytes_value,json=bytesValue,proto3,oneof"`
}

type QueryValue_VectorValue struct {
	VectorValue *QueryVector `protobuf:"bytes,7,opt,name=vector_value,json=vectorValue,proto3,oneof"`
}

type QueryValue_JsonValue struct {
	JsonValue string `protobuf:"bytes,8,opt,name=json_value,json=jsonValue,proto3,oneof"`
}

type QueryValue_TimestampValue struct {
	TimestampValue int64 `protobuf:"varint,9,opt,name=timestamp_value,json=timestampValue,proto3,oneof"`
}

type QueryValue_UuidValue struct {
	UuidValue []byte `protobuf:"bytes,10,opt,name=uuid_value,json=uuidValue,proto3,oneof"`
}

func (*QueryValue_NullValue) isQueryValue_Kind() {}

func (*QueryValue_BoolValue) isQueryValue_Kind() {}

func (*QueryValue_IntValue) isQueryValue_Kind() {}

func (*QueryValue_FloatValue) isQueryValue_Kind() {}

func (*QueryValue_TextValue) isQueryValue_Kind() {}

func (*QueryValue_BytesValue) isQueryValue_Kind() {}

func (*QueryValue_VectorValue) isQueryValue_Kind() {}

func (*QueryValue_JsonValue) isQueryValue_Kind() {}

func (*QueryValue_TimestampValue) isQueryValue_Kind() {}

func (*QueryValue_UuidValue) isQueryValue_Kind() {}

type QueryNull struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryNull) Reset() {
	*x = QueryNull{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[4]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryNull) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryNull) ProtoMessage() {}

func (x *QueryNull) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[4]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueryNull) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{4}
}

type QueryVector struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Values        []float32              `protobuf:"fixed32,1,rep,packed,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryVector) Reset() {
	*x = QueryVector{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[5]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryVector) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryVector) ProtoMessage() {}

func (x *QueryVector) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[5]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueryVector) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{5}
}

func (x *QueryVector) GetValues() []float32 {
	if x != nil {
		return x.Values
	}
	return nil
}

type QueryReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ok            bool                   `protobuf:"varint,1,opt,name=ok,proto3" json:"ok,omitempty"`
	Mode          string                 `protobuf:"bytes,2,opt,name=mode,proto3" json:"mode,omitempty"`
	Statement     string                 `protobuf:"bytes,3,opt,name=statement,proto3" json:"statement,omitempty"`
	Engine        string                 `protobuf:"bytes,4,opt,name=engine,proto3" json:"engine,omitempty"`
	Columns       []string               `protobuf:"bytes,5,rep,name=columns,proto3" json:"columns,omitempty"`
	RecordCount   uint64                 `protobuf:"varint,6,opt,name=record_count,json=recordCount,proto3" json:"record_count,omitempty"`
	ResultJson    string                 `protobuf:"bytes,7,opt,name=result_json,json=resultJson,proto3" json:"result_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryReply) Reset() {
	*x = QueryReply{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[6]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryReply) ProtoMessage() {}

func (x *QueryReply) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[6]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueryReply) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{6}
}

func (x *QueryReply) GetOk() bool {
	if x != nil {
		return x.Ok
	}
	return false
}

func (x *QueryReply) GetMode() string {
	if x != nil {
		return x.Mode
	}
	return ""
}

func (x *QueryReply) GetStatement() string {
	if x != nil {
		return x.Statement
	}
	return ""
}

func (x *QueryReply) GetEngine() string {
	if x != nil {
		return x.Engine
	}
	return ""
}

func (x *QueryReply) GetColumns() []string {
	if x != nil {
		return x.Columns
	}
	return nil
}

func (x *QueryReply) GetRecordCount() uint64 {
	if x != nil {
		return x.RecordCount
	}
	return 0
}

func (x *QueryReply) GetResultJson() string {
	if x != nil {
		return x.ResultJson
	}
	return ""
}

type AskRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Question      string                 `protobuf:"bytes,1,opt,name=question,proto3" json:"question,omitempty"`
	Provider      *string                `protobuf:"bytes,2,opt,name=provider,proto3,oneof" json:"provider,omitempty"`
	Model         *string                `protobuf:"bytes,3,opt,name=model,proto3,oneof" json:"model,omitempty"`
	Depth         *uint32                `protobuf:"varint,4,opt,name=depth,proto3,oneof" json:"depth,omitempty"`
	Limit         *uint32                `protobuf:"varint,5,opt,name=limit,proto3,oneof" json:"limit,omitempty"`
	MinScore      *float32               `protobuf:"fixed32,6,opt,name=min_score,json=minScore,proto3,oneof" json:"min_score,omitempty"`
	Collection    *string                `protobuf:"bytes,7,opt,name=collection,proto3,oneof" json:"collection,omitempty"`
	Temperature   *float32               `protobuf:"fixed32,8,opt,name=temperature,proto3,oneof" json:"temperature,omitempty"`
	Seed          *uint64                `protobuf:"varint,9,opt,name=seed,proto3,oneof" json:"seed,omitempty"`
	Strict        *bool                  `protobuf:"varint,10,opt,name=strict,proto3,oneof" json:"strict,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AskRequest) Reset() {
	*x = AskRequest{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[7]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskRequest) ProtoMessage() {}

func (x *AskRequest) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[7]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskRequest) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{7}
}

func (x *AskRequest) GetQuestion() string {
	if x != nil {
		return x.Question
	}
	return ""
}

func (x *AskRequest) GetProvider() string {
	if x != nil && x.Provider != nil {
		return *x.Provider
	}
	return ""
}

func (x *AskRequest) GetModel() string {
	if x != nil && x.Model != nil {
		return *x.Model
	}
	return ""
}

func (x *AskRequest) GetDepth() uint32 {
	if x != nil && x.Depth != nil {
		return *x.Depth
	}
	return 0
}

func (x *AskRequest) GetLimit() uint32 {
	if x != nil && x.Limit != nil {
		return *x.Limit
	}
	return 0
}

func (x *AskRequest) GetMinScore() float32 {
	if x != nil && x.MinScore != nil {
		return *x.MinScore
	}
	return 0
}

func (x *AskRequest) GetCollection() string {
	if x != nil && x.Collection != nil {
		return *x.Collection
	}
	return ""
}

func (x *AskRequest) GetTemperature() float32 {
	if x != nil && x.Temperature != nil {
		return *x.Temperature
	}
	return 0
}

func (x *AskRequest) GetSeed() uint64 {
	if x != nil && x.Seed != nil {
		return *x.Seed
	}
	return 0
}

func (x *AskRequest) GetStrict() bool {
	if x != nil && x.Strict != nil {
		return *x.Strict
	}
	return false
}

type AskReply struct {
	state                  protoimpl.MessageState `protogen:"open.v1"`
	Answer                 string                 `protobuf:"bytes,1,opt,name=answer,proto3" json:"answer,omitempty"`
	SourcesFlatJson        string                 `protobuf:"bytes,2,opt,name=sources_flat_json,json=sourcesFlatJson,proto3" json:"sources_flat_json,omitempty"`
	Citations              []*Citation            `protobuf:"bytes,3,rep,name=citations,proto3" json:"citations,omitempty"`
	Validation             *Validation            `protobuf:"bytes,4,opt,name=validation,proto3" json:"validation,omitempty"`
	Provider               string                 `protobuf:"bytes,5,opt,name=provider,proto3" json:"provider,omitempty"`
	Model                  string                 `protobuf:"bytes,6,opt,name=model,proto3" json:"model,omitempty"`
	PromptTokens           uint32                 `protobuf:"varint,7,opt,name=prompt_tokens,json=promptTokens,proto3" json:"prompt_tokens,omitempty"`
	CompletionTokens       uint32                 `protobuf:"varint,8,opt,name=completion_tokens,json=completionTokens,proto3" json:"completion_tokens,omitempty"`
	CostUsd                float64                `protobuf:"fixed64,9,opt,name=cost_usd,json=costUsd,proto3" json:"cost_usd,omitempty"`
	CacheHit               bool                   `protobuf:"varint,10,opt,name=cache_hit,json=cacheHit,proto3" json:"cache_hit,omitempty"`
	Mode                   string                 `protobuf:"bytes,11,opt,name=mode,proto3" json:"mode,omitempty"`
	RetryCount             uint32                 `protobuf:"varint,12,opt,name=retry_count,json=retryCount,proto3" json:"retry_count,omitempty"`
	ReasoningJson          string                 `protobuf:"bytes,13,opt,name=reasoning_json,json=reasoningJson,proto3" json:"reasoning_json,omitempty"`
	ExploratoryQueriesJson string                 `protobuf:"bytes,14,opt,name=exploratory_queries_json,json=exploratoryQueriesJson,proto3" json:"exploratory_queries_json,omitempty"`
	FinalQuery             *string                `protobuf:"bytes,15,opt,name=final_query,json=finalQuery,proto3,oneof" json:"final_query,omitempty"`
	FinalQueryParamsJson   string                 `protobuf:"bytes,16,opt,name=final_query_params_json,json=finalQueryParamsJson,proto3" json:"final_query_params_json,omitempty"`
	unknownFields          protoimpl.UnknownFields
	sizeCache              protoimpl.SizeCache
}

func (x *AskReply) Reset() {
	*x = AskReply{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[8]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskReply) ProtoMessage() {}

func (x *AskReply) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[8]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskReply) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{8}
}

func (x *AskReply) GetAnswer() string {
	if x != nil {
		return x.Answer
	}
	return ""
}

func (x *AskReply) GetSourcesFlatJson() string {
	if x != nil {
		return x.SourcesFlatJson
	}
	return ""
}

func (x *AskReply) GetCitations() []*Citation {
	if x != nil {
		return x.Citations
	}
	return nil
}

func (x *AskReply) GetValidation() *Validation {
	if x != nil {
		return x.Validation
	}
	return nil
}

func (x *AskReply) GetProvider() string {
	if x != nil {
		return x.Provider
	}
	return ""
}

func (x *AskReply) GetModel() string {
	if x != nil {
		return x.Model
	}
	return ""
}

func (x *AskReply) GetPromptTokens() uint32 {
	if x != nil {
		return x.PromptTokens
	}
	return 0
}

func (x *AskReply) GetCompletionTokens() uint32 {
	if x != nil {
		return x.CompletionTokens
	}
	return 0
}

func (x *AskReply) GetCostUsd() float64 {
	if x != nil {
		return x.CostUsd
	}
	return 0
}

func (x *AskReply) GetCacheHit() bool {
	if x != nil {
		return x.CacheHit
	}
	return false
}

func (x *AskReply) GetMode() string {
	if x != nil {
		return x.Mode
	}
	return ""
}

func (x *AskReply) GetRetryCount() uint32 {
	if x != nil {
		return x.RetryCount
	}
	return 0
}

func (x *AskReply) GetReasoningJson() string {
	if x != nil {
		return x.ReasoningJson
	}
	return ""
}

func (x *AskReply) GetExploratoryQueriesJson() string {
	if x != nil {
		return x.ExploratoryQueriesJson
	}
	return ""
}

func (x *AskReply) GetFinalQuery() string {
	if x != nil && x.FinalQuery != nil {
		return *x.FinalQuery
	}
	return ""
}

func (x *AskReply) GetFinalQueryParamsJson() string {
	if x != nil {
		return x.FinalQueryParamsJson
	}
	return ""
}

type AskStreamEvent struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Event         isAskStreamEvent_Event `protobuf_oneof:"event"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AskStreamEvent) Reset() {
	*x = AskStreamEvent{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[9]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskStreamEvent) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskStreamEvent) ProtoMessage() {}

func (x *AskStreamEvent) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[9]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskStreamEvent) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{9}
}

func (x *AskStreamEvent) GetEvent() isAskStreamEvent_Event {
	if x != nil {
		return x.Event
	}
	return nil
}

func (x *AskStreamEvent) GetSources() *AskSources {
	if x != nil {
		if x, ok := x.Event.(*AskStreamEvent_Sources); ok {
			return x.Sources
		}
	}
	return nil
}

func (x *AskStreamEvent) GetAnswerToken() *AskAnswerToken {
	if x != nil {
		if x, ok := x.Event.(*AskStreamEvent_AnswerToken); ok {
			return x.AnswerToken
		}
	}
	return nil
}

func (x *AskStreamEvent) GetValidation() *Validation {
	if x != nil {
		if x, ok := x.Event.(*AskStreamEvent_Validation); ok {
			return x.Validation
		}
	}
	return nil
}

func (x *AskStreamEvent) GetError() *AskStreamError {
	if x != nil {
		if x, ok := x.Event.(*AskStreamEvent_Error); ok {
			return x.Error
		}
	}
	return nil
}

type isAskStreamEvent_Event interface {
	isAskStreamEvent_Event()
}

type AskStreamEvent_Sources struct {
	Sources *AskSources `protobuf:"bytes,1,opt,name=sources,proto3,oneof"`
}

type AskStreamEvent_AnswerToken struct {
	AnswerToken *AskAnswerToken `protobuf:"bytes,2,opt,name=answer_token,json=answerToken,proto3,oneof"`
}

type AskStreamEvent_Validation struct {
	Validation *Validation `protobuf:"bytes,3,opt,name=validation,proto3,oneof"`
}

type AskStreamEvent_Error struct {
	Error *AskStreamError `protobuf:"bytes,4,opt,name=error,proto3,oneof"`
}

func (*AskStreamEvent_Sources) isAskStreamEvent_Event() {}

func (*AskStreamEvent_AnswerToken) isAskStreamEvent_Event() {}

func (*AskStreamEvent_Validation) isAskStreamEvent_Event() {}

func (*AskStreamEvent_Error) isAskStreamEvent_Event() {}

type AskSources struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	SourcesFlatJson string                 `protobuf:"bytes,1,opt,name=sources_flat_json,json=sourcesFlatJson,proto3" json:"sources_flat_json,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *AskSources) Reset() {
	*x = AskSources{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[10]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskSources) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskSources) ProtoMessage() {}

func (x *AskSources) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[10]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskSources) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{10}
}

func (x *AskSources) GetSourcesFlatJson() string {
	if x != nil {
		return x.SourcesFlatJson
	}
	return ""
}

type AskAnswerToken struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Text          string                 `protobuf:"bytes,1,opt,name=text,proto3" json:"text,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AskAnswerToken) Reset() {
	*x = AskAnswerToken{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[11]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskAnswerToken) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskAnswerToken) ProtoMessage() {}

func (x *AskAnswerToken) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[11]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskAnswerToken) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{11}
}

func (x *AskAnswerToken) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

type AskStreamError struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Code          uint32                 `protobuf:"varint,1,opt,name=code,proto3" json:"code,omitempty"`
	Message       string                 `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AskStreamError) Reset() {
	*x = AskStreamError{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[12]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AskStreamError) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AskStreamError) ProtoMessage() {}

func (x *AskStreamError) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[12]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AskStreamError) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{12}
}

func (x *AskStreamError) GetCode() uint32 {
	if x != nil {
		return x.Code
	}
	return 0
}

func (x *AskStreamError) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type Citation struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Marker        uint32                 `protobuf:"varint,1,opt,name=marker,proto3" json:"marker,omitempty"`
	Urn           string                 `protobuf:"bytes,2,opt,name=urn,proto3" json:"urn,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Citation) Reset() {
	*x = Citation{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[13]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Citation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Citation) ProtoMessage() {}

func (x *Citation) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[13]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Citation) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{13}
}

func (x *Citation) GetMarker() uint32 {
	if x != nil {
		return x.Marker
	}
	return 0
}

func (x *Citation) GetUrn() string {
	if x != nil {
		return x.Urn
	}
	return ""
}

type Validation struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ok            bool                   `protobuf:"varint,1,opt,name=ok,proto3" json:"ok,omitempty"`
	Warnings      []*ValidationItem      `protobuf:"bytes,2,rep,name=warnings,proto3" json:"warnings,omitempty"`
	Errors        []*ValidationItem      `protobuf:"bytes,3,rep,name=errors,proto3" json:"errors,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Validation) Reset() {
	*x = Validation{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[14]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Validation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Validation) ProtoMessage() {}

func (x *Validation) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[14]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Validation) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{14}
}

func (x *Validation) GetOk() bool {
	if x != nil {
		return x.Ok
	}
	return false
}

func (x *Validation) GetWarnings() []*ValidationItem {
	if x != nil {
		return x.Warnings
	}
	return nil
}

func (x *Validation) GetErrors() []*ValidationItem {
	if x != nil {
		return x.Errors
	}
	return nil
}

type ValidationItem struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          string                 `protobuf:"bytes,1,opt,name=kind,proto3" json:"kind,omitempty"`
	Detail        string                 `protobuf:"bytes,2,opt,name=detail,proto3" json:"detail,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ValidationItem) Reset() {
	*x = ValidationItem{}
	mi := &file_grpcx_proto_reddb_proto_msgTypes[15]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ValidationItem) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ValidationItem) ProtoMessage() {}

func (x *ValidationItem) ProtoReflect() protoreflect.Message {
	mi := &file_grpcx_proto_reddb_proto_msgTypes[15]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ValidationItem) Descriptor() ([]byte, []int) {
	return file_grpcx_proto_reddb_proto_rawDescGZIP(), []int{15}
}

func (x *ValidationItem) GetKind() string {
	if x != nil {
		return x.Kind
	}
	return ""
}

func (x *ValidationItem) GetDetail() string {
	if x != nil {
		return x.Detail
	}
	return ""
}

var File_grpcx_proto_reddb_proto protoreflect.FileDescriptor

const file_grpcx_proto_reddb_proto_rawDesc = "" +
	"\n" +
	"\x17grpcx/proto/reddb.proto\x12\breddb.v1\"\a\n" +
	"\x05Empty\"j\n" +
	"\vHealthReply\x12\x18\n" +
	"\ahealthy\x18\x01 \x01(\bR\ahealthy\x12\x14\n" +
	"\x05state\x18\x02 \x01(\tR\x05state\x12+\n" +
	"\x12checked_at_unix_ms\x18\x03 \x01(\x04R\x0fcheckedAtUnixMs\"\x99\x01\n" +
	"\fQueryRequest\x12\x14\n" +
	"\x05query\x18\x01 \x01(\tR\x05query\x12!\n" +
	"\fentity_types\x18\x02 \x03(\tR\ventityTypes\x12\"\n" +
	"\fcapabilities\x18\x03 \x03(\tR\fcapabilities\x12,\n" +
	"\x06params\x18\x04 \x03(\v2\x14.reddb.v1.QueryValueR\x06params\"\x9a\x03\n" +
	"\n" +
	"QueryValue\x124\n" +
	"\n" +
	"null_value\x18\x01 \x01(\v2\x13.reddb.v1.QueryNullH\x00R\tnullValue\x12\x1f\n" +
	"\n" +
	"bool_value\x18\x02 \x01(\bH\x00R\tboolValue\x12\x1d\n" +
	"\tint_value\x18\x03 \x01(\x03H\x00R\bintValue\x12!\n" +
	"\vfloat_value\x18\x04 \x01(\x01H\x00R\n" +
	"floatValue\x12\x1f\n" +
	"\n" +
	"text_value\x18\x05 \x01(\tH\x00R\ttextValue\x12!\n" +
	"\vbytes_value\x18\x06 \x01(\fH\x00R\n" +
	"bytesValue\x12:\n" +
	"\fvector_value\x18\a \x01(\v2\x15.reddb.v1.QueryVectorH\x00R\vvectorValue\x12\x1f\n" +
	"\n" +
	"json_value\x18\b \x01(\tH\x00R\tjsonValue\x12)\n" +
	"\x0ftimestamp_value\x18\t \x01(\x03H\x00R\x0etimestampValue\x12\x1f\n" +
	"\n" +
	"uuid_value\x18\n" +
	" \x01(\fH\x00R\tuuidValueB\x06\n" +
	"\x04kind\"\v\n" +
	"\tQueryNull\"%\n" +
	"\vQueryVector\x12\x16\n" +
	"\x06values\x18\x01 \x03(\x02R\x06values\"\xc4\x01\n" +
	"\n" +
	"QueryReply\x12\x0e\n" +
	"\x02ok\x18\x01 \x01(\bR\x02ok\x12\x12\n" +
	"\x04mode\x18\x02 \x01(\tR\x04mode\x12\x1c\n" +
	"\tstatement\x18\x03 \x01(\tR\tstatement\x12\x16\n" +
	"\x06engine\x18\x04 \x01(\tR\x06engine\x12\x18\n" +
	"\acolumns\x18\x05 \x03(\tR\acolumns\x12!\n" +
	"\frecord_count\x18\x06 \x01(\x04R\vrecordCount\x12\x1f\n" +
	"\vresult_json\x18\a \x01(\tR\n" +
	"resultJson\"\xaa\x03\n" +
	"\n" +
	"AskRequest\x12\x1a\n" +
	"\bquestion\x18\x01 \x01(\tR\bquestion\x12\x1f\n" +
	"\bprovider\x18\x02 \x01(\tH\x00R\bprovider\x88\x01\x01\x12\x19\n" +
	"\x05model\x18\x03 \x01(\tH\x01R\x05model\x88\x01\x01\x12\x19\n" +
	"\x05depth\x18\x04 \x01(\rH\x02R\x05depth\x88\x01\x01\x12\x19\n" +
	"\x05limit\x18\x05 \x01(\rH\x03R\x05limit\x88\x01\x01\x12 \n" +
	"\tmin_score\x18\x06 \x01(\x02H\x04R\bminScore\x88\x01\x01\x12#\n" +
	"\n" +
	"collection\x18\a \x01(\tH\x05R\n" +
	"collection\x88\x01\x01\x12%\n" +
	"\vtemperature\x18\b \x01(\x02H\x06R\vtemperature\x88\x01\x01\x12\x17\n" +
	"\x04seed\x18\t \x01(\x04H\aR\x04seed\x88\x01\x01\x12\x1b\n" +
	"\x06strict\x18\n" +
	" \x01(\bH\bR\x06strict\x88\x01\x01B\v\n" +
	"\t_providerB\b\n" +
	"\x06_modelB\b\n" +
	"\x06_depthB\b\n" +
	"\x06_limitB\f\n" +
	"\n" +
	"_min_scoreB\r\n" +
	"\v_collectionB\x0e\n" +
	"\f_temperatureB\a\n" +
	"\x05_seedB\t\n" +
	"\a_strict\"\xf5\x04\n" +
	"\bAskReply\x12\x16\n" +
	"\x06answer\x18\x01 \x01(\tR\x06answer\x12*\n" +
	"\x11sources_flat_json\x18\x02 \x01(\tR\x0fsourcesFlatJson\x120\n" +
	"\tcitations\x18\x03 \x03(\v2\x12.reddb.v1.CitationR\tcitations\x124\n" +
	"\n" +
	"validation\x18\x04 \x01(\v2\x14.reddb.v1.ValidationR\n" +
	"validation\x12\x1a\n" +
	"\bprovider\x18\x05 \x01(\tR\bprovider\x12\x14\n" +
	"\x05model\x18\x06 \x01(\tR\x05model\x12#\n" +
	"\rprompt_tokens\x18\a \x01(\rR\fpromptTokens\x12+\n" +
	"\x11completion_tokens\x18\b \x01(\rR\x10completionTokens\x12\x19\n" +
	"\bcost_usd\x18\t \x01(\x01R\acostUsd\x12\x1b\n" +
	"\tcache_hit\x18\n" +
	" \x01(\bR\bcacheHit\x12\x12\n" +
	"\x04mode\x18\v \x01(\tR\x04mode\x12\x1f\n" +
	"\vretry_count\x18\f \x01(\rR\n" +
	"retryCount\x12%\n" +
	"\x0ereasoning_json\x18\r \x01(\tR\rreasoningJson\x128\n" +
	"\x18exploratory_queries_json\x18\x0e \x01(\tR\x16exploratoryQueriesJson\x12$\n" +
	"\vfinal_query\x18\x0f \x01(\tH\x00R\n" +
	"finalQuery\x88\x01\x01\x125\n" +
	"\x17final_query_params_json\x18\x10 \x01(\tR\x14finalQueryParamsJsonB\x0e\n" +
	"\f_final_query\"\xf4\x01\n" +
	"\x0eAskStreamEvent\x120\n" +
	"\asources\x18\x01 \x01(\v2\x14.reddb.v1.AskSourcesH\x00R\asources\x12=\n" +
	"\fanswer_token\x18\x02 \x01(\v2\x18.reddb.v1.AskAnswerTokenH\x00R\vanswerToken\x126\n" +
	"\n" +
	"validation\x18\x03 \x01(\v2\x14.reddb.v1.ValidationH\x00R\n" +
	"validation\x120\n" +
	"\x05error\x18\x04 \x01(\v2\x18.reddb.v1.AskStreamErrorH\x00R\x05errorB\a\n" +
	"\x05event\"8\n" +
	"\n" +
	"AskSources\x12*\n" +
	"\x11sources_flat_json\x18\x01 \x01(\tR\x0fsourcesFlatJson\"$\n" +
	"\x0eAskAnswerToken\x12\x12\n" +
	"\x04text\x18\x01 \x01(\tR\x04text\">\n" +
	"\x0eAskStreamError\x12\x12\n" +
	"\x04code\x18\x01 \x01(\rR\x04code\x12\x18\n" +
	"\amessage\x18\x02 \x01(\tR\amessage\"4\n" +
	"\bCitation\x12\x16\n" +
	"\x06marker\x18\x01 \x01(\rR\x06marker\x12\x10\n" +
	"\x03urn\x18\x02 \x01(\tR\x03urn\"\x84\x01\n" +
	"\n" +
	"Validation\x12\x0e\n" +
	"\x02ok\x18\x01 \x01(\bR\x02ok\x124\n" +
	"\bwarnings\x18\x02 \x03(\v2\x18.reddb.v1.ValidationItemR\bwarnings\x120\n" +
	"\x06errors\x18\x03 \x03(\v2\x18.reddb.v1.ValidationItemR\x06errors\"<\n" +
	"\x0eValidationItem\x12\x12\n" +
	"\x04kind\x18\x01 \x01(\tR\x04kind\x12\x16\n" +
	"\x06detail\x18\x02 \x01(\tR\x06detail2\xe0\x01\n" +
	"\x05RedDb\x120\n" +
	"\x06Health\x12\x0f.reddb.v1.Empty\x1a\x15.reddb.v1.HealthReply\x125\n" +
	"\x05Query\x12\x16.reddb.v1.QueryRequest\x1a\x14.reddb.v1.QueryReply\x12/\n" +
	"\x03Ask\x12\x14.reddb.v1.AskRequest\x1a\x12.reddb.v1.AskReply\x12=\n" +
	"\tAskStream\x12\x14.reddb.v1.AskRequest\x1a\x18.reddb.v1.AskStreamEvent0\x01B0Z.github.com/reddb-io/reddb-go/grpcx/proto;protob\x06proto3"

var (
	file_grpcx_proto_reddb_proto_rawDescOnce sync.Once
	file_grpcx_proto_reddb_proto_rawDescData []byte
)

func file_grpcx_proto_reddb_proto_rawDescGZIP() []byte {
	file_grpcx_proto_reddb_proto_rawDescOnce.Do(func() {
		file_grpcx_proto_reddb_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_grpcx_proto_reddb_proto_rawDesc), len(file_grpcx_proto_reddb_proto_rawDesc)))
	})
	return file_grpcx_proto_reddb_proto_rawDescData
}

var file_grpcx_proto_reddb_proto_msgTypes = make([]protoimpl.MessageInfo, 16)
var file_grpcx_proto_reddb_proto_goTypes = []any{
	(*Empty)(nil),
	(*HealthReply)(nil),
	(*QueryRequest)(nil),
	(*QueryValue)(nil),
	(*QueryNull)(nil),
	(*QueryVector)(nil),
	(*QueryReply)(nil),
	(*AskRequest)(nil),
	(*AskReply)(nil),
	(*AskStreamEvent)(nil),
	(*AskSources)(nil),
	(*AskAnswerToken)(nil),
	(*AskStreamError)(nil),
	(*Citation)(nil),
	(*Validation)(nil),
	(*ValidationItem)(nil),
}
var file_grpcx_proto_reddb_proto_depIdxs = []int32{
	3,
	4,
	5,
	13,
	14,
	10,
	11,
	14,
	12,
	15,
	15,
	0,
	2,
	7,
	7,
	1,
	6,
	8,
	9,
	15,
	11,
	11,
	11,
	0,
}

func init() { file_grpcx_proto_reddb_proto_init() }
func file_grpcx_proto_reddb_proto_init() {
	if File_grpcx_proto_reddb_proto != nil {
		return
	}
	file_grpcx_proto_reddb_proto_msgTypes[3].OneofWrappers = []any{
		(*QueryValue_NullValue)(nil),
		(*QueryValue_BoolValue)(nil),
		(*QueryValue_IntValue)(nil),
		(*QueryValue_FloatValue)(nil),
		(*QueryValue_TextValue)(nil),
		(*QueryValue_BytesValue)(nil),
		(*QueryValue_VectorValue)(nil),
		(*QueryValue_JsonValue)(nil),
		(*QueryValue_TimestampValue)(nil),
		(*QueryValue_UuidValue)(nil),
	}
	file_grpcx_proto_reddb_proto_msgTypes[7].OneofWrappers = []any{}
	file_grpcx_proto_reddb_proto_msgTypes[8].OneofWrappers = []any{}
	file_grpcx_proto_reddb_proto_msgTypes[9].OneofWrappers = []any{
		(*AskStreamEvent_Sources)(nil),
		(*AskStreamEvent_AnswerToken)(nil),
		(*AskStreamEvent_Validation)(nil),
		(*AskStreamEvent_Error)(nil),
	}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_grpcx_proto_reddb_proto_rawDesc), len(file_grpcx_proto_reddb_proto_rawDesc)),
			NumEnums:      0,
			NumMessages:   16,
			NumExtensions: 0,
			NumServices:   1,
		},
		GoTypes:           file_grpcx_proto_reddb_proto_goTypes,
		DependencyIndexes: file_grpcx_proto_reddb_proto_depIdxs,
		MessageInfos:      file_grpcx_proto_reddb_proto_msgTypes,
	}.Build()
	File_grpcx_proto_reddb_proto = out.File
	file_grpcx_proto_reddb_proto_goTypes = nil
	file_grpcx_proto_reddb_proto_depIdxs = nil
}
