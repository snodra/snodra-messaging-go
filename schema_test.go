package snodra

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

type schAddress struct {
	Street string  `json:"street"`
	City   string  `json:"city"`
	Zip    *string `json:"zip"`
}

type schPlaceOrder struct {
	OrderID    string            `json:"orderId"`
	Quantity   int               `json:"quantity"`
	Price      float64           `json:"price"`
	Express    bool              `json:"express,omitempty"`
	Note       *string           `json:"note"`
	Tags       []string          `json:"tags"`
	Attributes map[string]string `json:"attributes"`
	PlacedAt   time.Time         `json:"placedAt"`
	Address    schAddress        `json:"address"`
	Extra      json.RawMessage   `json:"extra"`
}

func (schPlaceOrder) MessageType() string    { return "fixtures.PlaceOrder" }
func (schPlaceOrder) MessageVersion() uint32 { return 2 }

type schOrderPlaced struct {
	OrderID string `json:"orderId"`
}

func (schOrderPlaced) MessageType() string { return "fixtures.OrderPlaced" }

type schPlain struct {
	Count int `json:"count"`
}

type schQuery struct{}

func (schQuery) MessageType() string { return "fixtures.Query" }

type schZero struct{}

func (schZero) MessageType() string    { return "fixtures.Zero" }
func (schZero) MessageVersion() uint32 { return 0 }

type schPtrVersion struct{}

func (*schPtrVersion) MessageType() string    { return "fixtures.PtrVersion" }
func (*schPtrVersion) MessageVersion() uint32 { return 7 }

type schInitial struct {
	Rows []string `json:"rows"`
}

func (schInitial) MessageType() string    { return "fixtures.Initial" }
func (schInitial) MessageVersion() uint32 { return 3 }

type schUpdate struct {
	Row string `json:"row"`
}

type schWatch struct{}

func (schWatch) MessageType() string { return "fixtures.Watch" }

func canon(t *testing.T, text string) string {
	t.Helper()
	b, err := canonicalJSON([]byte(text))
	if err != nil {
		t.Fatalf("%v in %s", err, text)
	}
	return string(b)
}

func generate(t *testing.T, v any, title string) string {
	t.Helper()
	b, err := schemaOf(reflect.TypeOf(v), title)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func generateErr(t *testing.T, v any, title string) string {
	t.Helper()
	b, err := schemaOf(reflect.TypeOf(v), title)
	if err == nil {
		t.Fatalf("expected an error, got %s", b)
	}
	return err.Error()
}

func contains(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(text, p) {
			t.Errorf("%q is not in %s", p, text)
		}
	}
}

const goldenPlaceOrder = `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.PlaceOrder","type":"object",
 "properties":{"orderId":{"type":"string"},"quantity":{"type":"integer"},"price":{"type":"number"},
  "express":{"type":"boolean"},"note":{"anyOf":[{"type":"string"},{"type":"null"}]},
  "tags":{"type":"array","items":{"type":"string"}},
  "attributes":{"type":"object","additionalProperties":{"type":"string"}},
  "placedAt":{"type":"string","format":"date-time"},
  "address":{"type":"object","properties":{"street":{"type":"string"},"city":{"type":"string"},
   "zip":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["city","street"]},
  "extra":{}},
 "required":["address","attributes","extra","orderId","placedAt","price","quantity","tags"]}`

func TestTheGoldenFixtureGeneratesTheGoldenDocument(t *testing.T) {
	doc, err := payloadDocument[schPlaceOrder]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(2))
	is(t, doc.override, false)
	is(t, string(doc.schema), canon(t, goldenPlaceOrder))
}

func TestTheGeneratedDocumentIsCanonical(t *testing.T) {
	doc, _ := payloadDocument[schPlaceOrder]()
	again, err := canonicalJSON(doc.schema)
	if err != nil {
		t.Fatal(err)
	}
	is(t, string(again), string(doc.schema))
}

func TestTheReplyDocument(t *testing.T) {
	doc, err := responseDocument[schQuery, schOrderPlaced]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.OrderPlaced","type":"object",
 "properties":{"orderId":{"type":"string"}},"required":["orderId"]}`))
}

func TestAReplyThatIsAMessageKeepsItsOwnNameAndVersion(t *testing.T) {
	doc, err := responseDocument[schQuery, schPlaceOrder]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(2))
	contains(t, string(doc.schema), `"title":"fixtures.PlaceOrder"`)
}

func TestAPointerReplyDropsItsNullability(t *testing.T) {
	doc, err := responseDocument[schQuery, *schOrderPlaced]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.OrderPlaced","type":"object",
 "properties":{"orderId":{"type":"string"}},"required":["orderId"]}`))
	doc, err = responseDocument[schQuery, *schPlain]()
	if err != nil {
		t.Fatal(err)
	}
	contains(t, string(doc.schema), `"title":"fixtures.Query.Response"`, `"type":"object"`)
	if strings.Contains(string(doc.schema), "anyOf") {
		t.Errorf("top level nullability kept: %s", doc.schema)
	}
}

func TestEmptyReplyIsAnEmptyObjectTitledResponse(t *testing.T) {
	doc, err := responseDocument[schPlaceOrder, Empty]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.PlaceOrder.Response","type":"object"}`))
}

func TestAReplyWithoutAMessageTypeTakesTheRequestTitleAndVersionOne(t *testing.T) {
	doc, err := responseDocument[schInitial, schPlain]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Initial.Response","type":"object",
 "properties":{"count":{"type":"integer"}},"required":["count"]}`))
}

func TestAListReplyKeepsItsElementType(t *testing.T) {
	doc, err := responseDocument[schQuery, []schOrderPlaced]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Query.Response","type":"array",
 "items":{"type":"object","properties":{"orderId":{"type":"string"}},"required":["orderId"]}}`))
}

func TestAStreamItemIsTheItemTypeWithItsOwnNameAndVersion(t *testing.T) {
	doc, err := responseDocument[schQuery, schInitial]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(3))
	contains(t, string(doc.schema), `"title":"fixtures.Initial"`)
}

func TestASubscriptionResponseHoldsInitialAndUpdateUnderDefs(t *testing.T) {
	doc, err := subscriptionDocument[schWatch, schInitial, schUpdate]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(3))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Watch.Response","type":"object",
 "$defs":{"initial":{"type":"object","properties":{"rows":{"type":"array","items":{"type":"string"}}},"required":["rows"]},
          "update":{"type":"object","properties":{"row":{"type":"string"}},"required":["row"]}}}`))
}

func TestASubscriptionWithAListInitialIsVersionOneAndNeverNull(t *testing.T) {
	doc, err := subscriptionDocument[schWatch, []schUpdate, *schUpdate]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Watch.Response","type":"object",
 "$defs":{"initial":{"type":"array","items":{"type":"object","properties":{"row":{"type":"string"}},"required":["row"]}},
          "update":{"type":"object","properties":{"row":{"type":"string"}},"required":["row"]}}}`))
}

func TestASubscriptionWithAnyInitialIsAnEmptySchema(t *testing.T) {
	doc, err := subscriptionDocument[schWatch, any, json.RawMessage]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	contains(t, string(doc.schema), `"$defs":{"initial":{},"update":{}}`)
}

type schPriority string

func (schPriority) EnumValues() []string { return []string{"low", "normal", "high"} }

type schOrderID string

type schHolder struct {
	Priority schPriority  `json:"priority"`
	ID       schOrderID   `json:"id"`
	Maybe    *schPriority `json:"maybe"`
}

func TestAnEnumListsItsValuesInOrderAndAWrapperTakesItsUnderlyingType(t *testing.T) {
	is(t, generate(t, schHolder{}, "fixtures.Holder"), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Holder","type":"object",
 "properties":{"priority":{"type":"string","enum":["low","normal","high"]},"id":{"type":"string"},
  "maybe":{"anyOf":[{"type":"string","enum":["low","normal","high"]},{"type":"null"}]}},
 "required":["id","priority"]}`))
}

func TestATopLevelAnyOrRawMessageIsOnlyTheEnvelope(t *testing.T) {
	want := canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Any"}`)
	is(t, generate(t, json.RawMessage(nil), "fixtures.Any"), want)
	b, err := schemaOf(reflect.TypeFor[any](), "fixtures.Any")
	if err != nil {
		t.Fatal(err)
	}
	is(t, string(b), want)
	b, err = schemaOf(reflect.TypeFor[*json.RawMessage](), "fixtures.Any")
	if err != nil {
		t.Fatal(err)
	}
	is(t, string(b), want)
}

func TestAMessageWithoutFieldsIsAnObjectWithoutProperties(t *testing.T) {
	is(t, generate(t, struct{}{}, "fixtures.None"), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.None","type":"object"}`))
}

type schTags struct {
	Renamed  string `json:"wire_name"`
	Plain    int
	Skipped  string `json:"-"`
	Dash     string `json:"-,"` //nolint:staticcheck // intentional: the key is named "-"
	hidden   string
	Empty    string `json:"empty,omitempty"`
	Zero     int    `json:",omitzero"`
	Quoted   int    `json:"quoted,string"`
	Pointer  *int   `json:"pointer"`
	AnyField any    `json:"anyField"`
	Raw      json.RawMessage
	RawPtr   *json.RawMessage `json:"rawPtr"`
	AnyPtr   *any             `json:"anyPtr"`
}

func TestFieldsFollowEncodingJSON(t *testing.T) {
	got := generate(t, schTags{hidden: "unexported fields are skipped"}, "fixtures.Tags")
	is(t, got, canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Tags","type":"object",
 "properties":{"wire_name":{"type":"string"},"Plain":{"type":"integer"},"-":{"type":"string"},"empty":{"type":"string"},
  "Zero":{"type":"integer"},"quoted":{"type":"string"},
  "pointer":{"anyOf":[{"type":"integer"},{"type":"null"}]},"anyField":{},"Raw":{},
  "rawPtr":{"anyOf":[{},{"type":"null"}]},"anyPtr":{"anyOf":[{},{"type":"null"}]}},
 "required":["-","Plain","Raw","anyField","quoted","wire_name"]}`))
}

type schBase struct {
	ID    string `json:"id"`
	Shade string `json:"shade"`
}

type schOther struct {
	Shade string `json:"shade"`
	Only  int    `json:"only"`
}

type schEmbedded struct {
	schBase
	*schOther
	ID   int    `json:"id"`
	Self string `json:"self,omitempty"`
}

type schEmbeddedRaw struct {
	schPlain
}

func TestEmbeddedStructsAreFlattenedAsEncodingJSONDoes(t *testing.T) {
	got := generate(t, schEmbedded{}, "fixtures.Embedded")
	is(t, got, canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.Embedded","type":"object",
 "properties":{"id":{"type":"integer"},"only":{"type":"integer"},"self":{"type":"string"}},
 "required":["id"]}`))
	// schBase.Shade and schOther.Shade collide at one depth, so encoding/json writes neither.
	if strings.Contains(got, "shade") {
		t.Errorf("an ambiguous embedded name is described: %s", got)
	}
	is(t, generate(t, schEmbeddedRaw{}, "fixtures.EmbeddedRaw"), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.EmbeddedRaw","type":"object",
 "properties":{"count":{"type":"integer"}},"required":["count"]}`))
}

func keysOf(t *testing.T, document []byte, at ...string) []string {
	t.Helper()
	var tree map[string]any
	if err := json.Unmarshal(document, &tree); err != nil {
		t.Fatal(err)
	}
	var node any = tree
	for _, k := range at {
		node = node.(map[string]any)[k]
	}
	var keys []string
	for k := range node.(map[string]any) {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestTheGeneratedPropertyNamesAreTheKeysTheDefaultCodecWrites(t *testing.T) {
	cases := []any{
		schPlaceOrder{}, schTags{Raw: json.RawMessage(`1`), AnyField: 1}, schEmbedded{schOther: &schOther{}},
		schEmbeddedRaw{}, schHolder{}, schAddress{},
	}
	for _, v := range cases {
		written, err := JSON.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var object map[string]json.RawMessage
		if err := json.Unmarshal(written, &object); err != nil {
			t.Fatal(err)
		}
		var wrote []string
		for k := range object {
			wrote = append(wrote, k)
		}
		sort.Strings(wrote)
		schema := generate(t, v, "fixtures.X")
		if got := keysOf(t, []byte(schema), "properties"); !reflect.DeepEqual(got, wrote) {
			// omitempty and nil pointers legitimately leave keys out of one value; all of them must be properties
			for _, k := range wrote {
				if !contains2(got, k) {
					t.Errorf("%T: the codec writes %q, the schema does not describe it: %s", v, k, schema)
				}
			}
		}
	}
	// A value that sets every optional field makes the two key sets equal.
	note, extra := "n", json.RawMessage(`{}`)
	full := schPlaceOrder{Express: true, Note: &note, Extra: extra}
	written, _ := JSON.Marshal(full)
	var object map[string]any
	_ = json.Unmarshal(written, &object)
	var wrote []string
	for k := range object {
		wrote = append(wrote, k)
	}
	sort.Strings(wrote)
	if got := keysOf(t, []byte(generate(t, full, "fixtures.PlaceOrder")), "properties"); !reflect.DeepEqual(got, wrote) {
		t.Errorf("properties %v, codec keys %v", got, wrote)
	}
}

func contains2(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

type schWidths struct {
	I   int
	I8  int8
	I16 int16
	I32 int32
	I64 int64
	U   uint
	U8  uint8
	U16 uint16
	U32 uint32
	U64 uint64
	P   uintptr
	R   rune
	F32 float32
	F64 float64
	Num json.Number
	Raw []byte
	Arr [3]string
	Gen []map[string][]int
}

func TestEveryNumericWidthIsAccepted(t *testing.T) {
	got := generate(t, schWidths{}, "fixtures.Widths")
	for _, k := range []string{"I", "I8", "I16", "I32", "I64", "U", "U8", "U16", "U32", "U64", "P", "R"} {
		contains(t, got, `"`+k+`":{"type":"integer"}`)
	}
	contains(t, got, `"F32":{"type":"number"}`, `"F64":{"type":"number"}`, `"Num":{"type":"number"}`,
		`"Raw":{"contentEncoding":"base64","type":"string"}`,
		`"Arr":{"items":{"type":"string"},"type":"array"}`,
		`"Gen":{"items":{"additionalProperties":{"items":{"type":"integer"},"type":"array"},"type":"object"},"type":"array"}`)
}

func TestRuneAndBytesAreWrittenAsEncodingJSONWritesThem(t *testing.T) {
	written, _ := JSON.Marshal(schWidths{R: 'a', Raw: []byte("hi")})
	contains(t, string(written), `"R":97`, `"Raw":"aGk="`)
}

type schNode struct {
	Next *schNode `json:"next"`
}

type schTree struct {
	Children []schTree `json:"children"`
}

type schMutualA struct{ B *schMutualB }
type schMutualB struct{ A []schMutualA }

type schBad struct {
	Ch chan int `json:"ch"`
}

type schNestedBad struct {
	Inner struct{ Fn func() } `json:"inner"`
}

func TestARecursiveTypeFailsNamingTheTypeTheFieldAndTheOverride(t *testing.T) {
	got := generateErr(t, schNode{}, "fixtures.Node")
	contains(t, got, "Cannot generate a JSON Schema for message type 'fixtures.Node'", "field 'Next'", "recursive",
		"Describe it with a checked-in JSON Schema returned by JSONSchema() on the message type.")
	contains(t, generateErr(t, schTree{}, "fixtures.Tree"), "field 'Children'", "recursive")
	contains(t, generateErr(t, schMutualA{}, "fixtures.Mutual"), "field 'B.A'", "recursive")
}

func TestAnUnsupportedFieldTypeFailsNamingTheField(t *testing.T) {
	contains(t, generateErr(t, schBad{}, "fixtures.Bad"), "'fixtures.Bad'", "field 'Ch'", "chan int")
	contains(t, generateErr(t, schNestedBad{}, "fixtures.NestedBad"), "field 'Inner.Fn'")
	contains(t, generateErr(t, make(chan int), "fixtures.Chan"), "the message type")
}

type schDurations struct {
	Wait time.Duration `json:"wait"`
}

type schOtherDuration time.Duration

type schWraps struct {
	Wait schOtherDuration `json:"wait"`
}

type schIntKeys struct {
	M map[int]string `json:"m"`
}

type schNamedKeys struct {
	M map[schOrderID]string `json:"m"`
}

type schPoly struct {
	Shape interface{ Area() float64 } `json:"shape"`
}

type schErrField struct {
	Err error `json:"err"`
}

func TestAMapKeyedByANamedStringTypeIsAccepted(t *testing.T) {
	is(t, generate(t, schNamedKeys{}, "fixtures.N"), canon(t, `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.N","type":"object",
 "properties":{"m":{"type":"object","additionalProperties":{"type":"string"}}},"required":["m"]}`))
}

func TestDurationsIntegerKeyedMapsAndPolymorphicFieldsAreRefused(t *testing.T) {
	contains(t, generateErr(t, schDurations{}, "fixtures.D"), "field 'Wait'", "time.Duration")
	contains(t, generateErr(t, schIntKeys{}, "fixtures.K"), "field 'M'", "string keys")
	contains(t, generateErr(t, schPoly{}, "fixtures.P"), "field 'Shape'", "polymorphic")
	contains(t, generateErr(t, schErrField{}, "fixtures.E"), "field 'Err'", "polymorphic")
}

func TestADefinedTypeOverADurationIsAnIntegerLikeAnyOtherWrapper(t *testing.T) {
	contains(t, generate(t, schWraps{}, "fixtures.W"), `"wait":{"type":"integer"}`)
}

type schUUID [16]byte

func (u schUUID) MarshalText() ([]byte, error) { return []byte("x"), nil }

type schCustom struct{}

func (c schCustom) MarshalJSON() ([]byte, error) { return []byte("1"), nil }

type schHoldsCustom struct {
	ID    schUUID    `json:"id"`
	Other *schCustom `json:"other"`
}

func TestAMarshalerOtherThanTimeIsRefusedWithoutAnOverride(t *testing.T) {
	got := generateErr(t, schHoldsCustom{}, "fixtures.Custom")
	contains(t, got, "field 'ID'", "json.Marshaler or encoding.TextMarshaler")
	contains(t, generateErr(t, struct {
		O *schCustom `json:"o"`
	}{}, "fixtures.Custom"), "field 'O'")
	// time.Time implements both and is still a date-time.
	contains(t, generate(t, struct{ T *time.Time }{}, "fixtures.T"), `"format":"date-time"`)
}

type schOverridden struct {
	Next *schOverridden
}

func (schOverridden) MessageType() string { return "fixtures.Overridden" }
func (schOverridden) JSONSchema() []byte {
	return []byte(`{ "title" : "fixtures.Overridden", "type":"object","x":1.50, "a":[1e2,-0.0] }`)
}

func TestAnOverrideWinsIsSentAsWrittenAndFlagged(t *testing.T) {
	doc, err := payloadDocument[schOverridden]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.override, true)
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), `{ "title" : "fixtures.Overridden", "type":"object","x":1.50, "a":[1e2,-0.0] }`)
}

type schOverrideReply struct{}

func (schOverrideReply) JSONSchema() []byte { return []byte(`{"type":"object","title":"mine"}`) }

func TestAnOverrideOnAReplyWithoutANameIsFoundOnTheSameType(t *testing.T) {
	doc, err := responseDocument[schQuery, schOverrideReply]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.override, true)
	is(t, doc.version, uint32(1))
	is(t, string(doc.schema), `{"type":"object","title":"mine"}`)
}

type schOverrideProbe struct{}

var probeBytes []byte

func (schOverrideProbe) MessageType() string { return "fixtures.Probe" }
func (schOverrideProbe) JSONSchema() []byte  { return probeBytes }

func overrideErr(t *testing.T, raw []byte) string {
	t.Helper()
	probeBytes = raw
	_, err := payloadDocument[schOverrideProbe]()
	if err == nil {
		t.Fatalf("expected the override to be refused")
	}
	contains(t, err.Error(), "'fixtures.Probe'")
	return err.Error()
}

func TestAnOverrideIsCheckedInOrder(t *testing.T) {
	contains(t, overrideErr(t, []byte("\xEF\xBB\xBF{}")), "byte order mark")
	contains(t, overrideErr(t, []byte("{\"a\":\"\xff\"}")), "not valid UTF-8")
	big := []byte(`{"a":"` + strings.Repeat("x", 65*1024) + `"}`)
	contains(t, overrideErr(t, big), "over the limit of 65536 bytes")
	contains(t, overrideErr(t, []byte(`[1]`)), "must be a JSON object")
	contains(t, overrideErr(t, []byte(``)), "must be a JSON object")
	contains(t, overrideErr(t, []byte(strings.Repeat(`{"a":`, 101)+`0`+strings.Repeat(`}`, 101))), "101 levels")
	contains(t, overrideErr(t, []byte(`{"a":1,"a":2}`)), "duplicate key")
	contains(t, overrideErr(t, []byte(`{"a":{"b":1,"b":1}}`)), "duplicate key")
	contains(t, overrideErr(t, []byte(`{"a":1} {}`)), "unexpected content")
	contains(t, overrideErr(t, []byte(`{"a":1}x`)), "")
	contains(t, overrideErr(t, []byte(`{"a":`)), "")
	// Order: a BOM beats size and shape; an invalid UTF-8 beats size.
	contains(t, overrideErr(t, append([]byte("\xEF\xBB\xBF"), big...)), "byte order mark")
	contains(t, overrideErr(t, append([]byte("\xff"), big...)), "not valid UTF-8")
}

func TestAnOverrideAtTheLimitsIsAccepted(t *testing.T) {
	probeBytes = []byte(`{"a":"` + strings.Repeat("x", 64*1024-8) + `"}`)
	is(t, len(probeBytes), 64*1024)
	if _, err := payloadDocument[schOverrideProbe](); err != nil {
		t.Fatal(err)
	}
	probeBytes = []byte(strings.Repeat(`{"a":`, 99) + `[0]` + strings.Repeat(`}`, 99))
	if _, err := payloadDocument[schOverrideProbe](); err != nil {
		t.Fatal(err)
	}
	probeBytes = []byte(strings.Repeat(`{"a":`, 100) + `0` + strings.Repeat(`}`, 100))
	if _, err := payloadDocument[schOverrideProbe](); err != nil {
		t.Fatal(err)
	}
	probeBytes = []byte(strings.Repeat(`{"a":`, 101) + `0` + strings.Repeat(`}`, 101))
	contains(t, overrideErr(t, probeBytes), "101 levels")
	probeBytes = nil
}

func TestACopyOfTheOverrideIsKept(t *testing.T) {
	raw := []byte(`{"type":"object"}`)
	probeBytes = raw
	doc, err := payloadDocument[schOverrideProbe]()
	if err != nil {
		t.Fatal(err)
	}
	raw[2] = 'X'
	is(t, string(doc.schema), `{"type":"object"}`)
	probeBytes = nil
}

func TestAGeneratedDocumentOver64KiBFailsNamingTheType(t *testing.T) {
	fields := make([]reflect.StructField, 0, 3000)
	for i := 0; i < 3000; i++ {
		fields = append(fields, reflect.StructField{
			Name: "Field" + strings.Repeat("A", 20) + string(rune('A'+i/676%26)) + string(rune('A'+i/26%26)) + string(rune('A'+i%26)),
			Type: reflect.TypeFor[string](),
		})
	}
	big := reflect.New(reflect.StructOf(fields)).Elem().Interface()
	b, err := schemaOf(reflect.TypeOf(big), "fixtures.Big")
	if err != nil {
		t.Fatal(err)
	}
	err = checkLimits("fixtures.Big", b)
	if err == nil {
		t.Fatalf("a %d byte document passed", len(b))
	}
	contains(t, err.Error(), "'fixtures.Big'", "64 KiB")
}

func TestAGeneratedDocumentNestedOver100LevelsFailsNamingTheType(t *testing.T) {
	typ := reflect.TypeFor[string]()
	for i := 0; i < 101; i++ {
		typ = reflect.SliceOf(typ)
	}
	doc, err := schemaOf(typ, "fixtures.Deep")
	if err != nil {
		t.Fatal(err)
	}
	err = checkLimits("fixtures.Deep", doc)
	if err == nil {
		t.Fatal("a document nested 101 arrays deep passed")
	}
	contains(t, err.Error(), "'fixtures.Deep'", "levels deep")
}

func TestCheckLimitsAcceptsTheLimitsAndRejectsMore(t *testing.T) {
	if err := checkLimits("t", []byte(`{"a":"`+strings.Repeat("x", 64*1024-8)+`"}`)); err != nil {
		t.Fatal(err)
	}
	if err := checkLimits("t", []byte(`{"a":"`+strings.Repeat("x", 64*1024-7)+`"}`)); err == nil {
		t.Fatal("65537 bytes passed")
	}
	if err := checkLimits("t", []byte(strings.Repeat(`{"a":`, 99)+`[]`+strings.Repeat(`}`, 99))); err != nil {
		t.Fatal(err)
	}
	if err := checkLimits("t", []byte(strings.Repeat(`{"a":`, 100)+`[]`+strings.Repeat(`}`, 100))); err == nil {
		t.Fatal("depth 101 passed")
	}
}

func TestBracketsInsideStringsDoNotCountAsDepth(t *testing.T) {
	if err := checkLimits("t", []byte(`{"a":"`+strings.Repeat("[", 500)+`","b":"\"`+strings.Repeat("{", 500)+`"}`)); err != nil {
		t.Fatal(err)
	}
}

func TestCanonicalSortsKeysByCodePointAndDropsWhitespace(t *testing.T) {
	got, err := canonicalJSON([]byte(" { \"b\" : [ 1 , {\"z\":null,\"a\":true} ] ,\n\"a\":\"x\\u0041\",\"\U0001F600\":0,\"\uFF5E\":0 } "))
	if err != nil {
		t.Fatal(err)
	}
	// U+FF5E sorts before U+1F600 by code point, though after it in UTF-16.
	is(t, string(got), "{\"a\":\"xA\",\"b\":[1,{\"a\":true,\"z\":null}],\"\uFF5E\":0,\"\U0001F600\":0}")
}

func TestCanonicalKeepsNumberTextAsWritten(t *testing.T) {
	got, _ := canonicalJSON([]byte(`{"a":[1.50,1e2,-0.0,12345678901234567890]}`))
	is(t, string(got), `{"a":[1.50,1e2,-0.0,12345678901234567890]}`)
}

func TestCanonicalDoesNotEscapeHTMLCharacters(t *testing.T) {
	got, _ := canonicalJSON([]byte(`{"a":"<&>"}`))
	is(t, string(got), `{"a":"<&>"}`)
}

func TestCanonicalRejectsContentThatIsNotOneJSONValue(t *testing.T) {
	for _, bad := range []string{``, `{`, `{"a":1}{}`, `{"a":1,"a":2}`, `[1,`, `{"a":1}]`, `nope`} {
		if _, err := canonicalJSON([]byte(bad)); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestAMessageTypeDeclaresItsVersionAndDefaultsToOne(t *testing.T) {
	doc, err := payloadDocument[schQuery]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(1))
	doc, err = payloadDocument[*schPtrVersion]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.version, uint32(7))
}

func TestVersionZeroFailsNamingTheType(t *testing.T) {
	_, err := payloadDocument[schZero]()
	if err == nil {
		t.Fatal("version 0 was accepted")
	}
	contains(t, err.Error(), "'fixtures.Zero'", "version 0")
	_, err = responseDocument[schQuery, schZero]()
	if err == nil {
		t.Fatal("a reply of version 0 was accepted")
	}
	contains(t, err.Error(), "'fixtures.Zero'")
}

type schPanics struct{}

func (schPanics) MessageType() string    { return "fixtures.Panics" }
func (schPanics) MessageVersion() uint32 { panic("boom") }

func TestAPanickingMethodIsAnErrorNotACrash(t *testing.T) {
	_, err := payloadDocument[schPanics]()
	if err == nil {
		t.Fatal("expected an error")
	}
	contains(t, err.Error(), "MessageVersion panicked: boom")
}

func TestAPointerMessageOverrideAndVersionAreFound(t *testing.T) {
	doc, err := payloadDocument[*schOverridden]()
	if err != nil {
		t.Fatal(err)
	}
	is(t, doc.override, true)
}
