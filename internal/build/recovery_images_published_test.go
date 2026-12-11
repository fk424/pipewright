package build

import (
	"context"
	"strings"
	"testing"

	"github.com/huangchengsir/pipewright/internal/runretry"
)

func TestPublishedCheckpointImageRequiresMatchingManifest(t *testing.T) {
	digest := "sha256:" + strings.Repeat("b", 64)
	image := runretry.ImageRef{Ref: "registry.invalid/app:stable", Digest: digest, Metadata: map[string]any{
		"pushed": true, "digestRepository": "registry.invalid/app", "digest": digest,
	}}
	b := &Builder{driver: &recordingDriver{}}
	if err := b.validateRecoveryImages(context.Background(), map[string]runretry.ImageRef{"push": image}); err != nil {
		t.Fatalf("published image should be validated without local Docker: %v", err)
	}
	for name, mutate := range map[string]func(*runretry.ImageRef){
		"missing manifest":   func(i *runretry.ImageRef) { i.Digest = "" },
		"different manifest": func(i *runretry.ImageRef) { i.Digest = "sha256:" + strings.Repeat("c", 64) },
		"wrong repository":   func(i *runretry.ImageRef) { i.Metadata["digestRepository"] = "registry.invalid/other" },
		"unpublished":        func(i *runretry.ImageRef) { i.Metadata["pushed"] = false },
	} {
		t.Run(name, func(t *testing.T) {
			copy := image
			copy.Metadata = map[string]any{}
			for k, v := range image.Metadata {
				copy.Metadata[k] = v
			}
			mutate(&copy)
			if err := b.validateRecoveryImages(context.Background(), map[string]runretry.ImageRef{"push": copy}); err == nil {
				t.Fatal("expected identity validation to fail")
			}
		})
	}
}
