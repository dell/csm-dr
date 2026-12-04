/*
Copyright © 2026 Dell Inc. or its subsidiaries. All Rights Reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"

	drv1 "github.com/dell/csm-dr/api/v1"
)

func TestCSIFunctionsReturnUnmarshalErrors(t *testing.T) {
	operations := []string{
		"NodeStageVolume",
		"NodePublishVolume",
		"NodeUnpublishVolume",
		"NodeUnstageVolume",
		"ControllerPublishVolume",
		"ControllerUnpublishVolume",
	}

	for _, operation := range operations {
		t.Run(operation, func(t *testing.T) {
			csiFunction, err := getCSIFunction(operation)
			if err != nil {
				t.Fatalf("getCSIFunction(%q) returned an error: %v", operation, err)
			}

			result, err := csiFunction(context.Background(), nil, drv1.JournalEntry{
				Operation: operation,
				Request:   []byte("corrupted protobuf"),
			})
			if err == nil {
				t.Fatal("expected protobuf unmarshaling error")
			}
			if result != nil {
				t.Fatalf("expected nil result, got %v", result)
			}
		})
	}
}
