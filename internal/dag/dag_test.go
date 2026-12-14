package dag

import "testing"

func TestCheck(t *testing.T) {
	ok := map[string][]string{"a": nil, "b": {"a"}, "c": {"a", "b"}}
	if err := Check(ok); err != nil {
		t.Fatal(err)
	}
	if err := Check(map[string][]string{"a": {"x"}}); err == nil {
		t.Fatal("want unknown dep error")
	}
	err := Check(map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"a"}})
	if err == nil || err.Error() != "cycle: a -> b -> c -> a" {
		t.Fatalf("got %v", err)
	}
	if Check(map[string][]string{"a": {"a"}}) == nil {
		t.Fatal("self loop")
	}
}
