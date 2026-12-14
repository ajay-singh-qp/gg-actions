package pipeline

import "testing"

func TestParse(t *testing.T) {
	p, err := Parse([]byte("name: x\njobs:\n  a: {image: i, run: r}\n  b: {image: i, run: r, needs: [a], timeout: 120s}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if p.Jobs["b"].Timeout.Seconds() != 120 || p.Jobs["a"].Timeout != DefaultTimeout {
		t.Fatal("timeouts")
	}
	for _, bad := range []string{
		"jobs: {}",
		"jobs:\n  a: {image: i}\n",
		"jobs:\n  a: {image: i, run: r, needs: [z]}\n",
		"jobs:\n  a: {image: i, run: r, needs: [b]}\n  b: {image: i, run: r, needs: [a]}\n",
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("want error for %q", bad)
		}
	}
}
