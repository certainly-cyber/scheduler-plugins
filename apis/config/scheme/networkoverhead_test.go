/*
Copyright 2026 The Kubernetes Authors.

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

package scheme

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/scheduler-plugins/apis/config"
	v1 "sigs.k8s.io/scheduler-plugins/apis/config/v1"
)

// ===== BEGIN M1/M2 =====

func TestNetworkOverheadConfiguration(t *testing.T) {
	for _, folder := range []string{"appgroup", "networktopology"} {
		src, err := os.ReadFile(filepath.Join("..", "..", "..", "manifests", folder, "scheduler-config.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		// Decode the actual examples and all combinations of true, false and omitted.
		for _, tc := range []struct {
			name, intra, cold string
		}{
			{"both", "true", "true"},
			{"intra-only", "true", "false"},
			{"cold-only", "false", "true"},
			{"off", "false", "false"},
			{"legacy-intra", "true", ""},
			{"omitted-intra", "", "true"},
			{"false-omitted", "false", ""},
			{"omitted-false", "", "false"},
			{"omitted", "", ""},
		} {
			t.Run(folder+"/"+tc.name, func(t *testing.T) {
				yaml := string(src)
				for key, value := range map[string]string{
					"enableIntraDeploymentDependency": tc.intra,
					"enableColdStartOptimization":     tc.cold,
				} {
					line := key + ": true"
					if strings.Count(yaml, line) != 1 {
						t.Fatalf("expected one enabled example for %s", key)
					}
					replacement := ""
					if value != "" {
						replacement = key + ": " + value
					}
					yaml = strings.Replace(yaml, line, replacement, 1)
				}
				wantIntra, wantCold := tc.intra == "true", tc.cold == "true"
				obj, _, err := Codecs.UniversalDecoder().Decode([]byte(yaml), nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				cfg := obj.(*schedconfig.KubeSchedulerConfiguration)
				for _, pl := range cfg.Profiles[0].PluginConfig {
					if pl.Name != "NetworkOverhead" {
						continue
					}
					in := pl.Args.(*config.NetworkOverheadArgs)
					if in.EnableIntraDeploymentDependency != wantIntra || in.EnableColdStartOptimization != wantCold {
						t.Fatalf("internal args: %+v", in)
					}
					var out v1.NetworkOverheadArgs
					if err := Scheme.Convert(in, &out, nil); err != nil {
						t.Fatal(err)
					}
					if out.EnableIntraDeploymentDependency != wantIntra || out.EnableColdStartOptimization != wantCold {
						t.Fatalf("external args: %+v", out)
					}
					return
				}
				t.Fatal("NetworkOverhead pluginConfig missing")
			})
		}
	}
}

func TestNetworkOverheadIntraLimitConfiguration(t *testing.T) {
	// Use a fixed profile so changing the limit in either example cannot break this test.
	const profile = `apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
profiles:
- schedulerName: test-network
  pluginConfig:
  - name: NetworkOverhead
    args:
      enableIntraDeploymentDependency: true
`
	for _, tc := range []struct {
		name, setting string
		want          *int64
	}{
		{"omitted", "", nil},
		{"zero", "intraDeploymentMaxNetworkCost: 0", ptr.To[int64](0)},
		{"custom", "intraDeploymentMaxNetworkCost: 7", ptr.To[int64](7)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yaml := profile + "      " + tc.setting + "\n"
			obj, _, err := Codecs.UniversalDecoder().Decode([]byte(yaml), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			cfg := obj.(*schedconfig.KubeSchedulerConfiguration)
			for _, pl := range cfg.Profiles[0].PluginConfig {
				if pl.Name != "NetworkOverhead" {
					continue
				}
				in := pl.Args.(*config.NetworkOverheadArgs)
				var out v1.NetworkOverheadArgs
				if err := Scheme.Convert(in, &out, nil); err != nil {
					t.Fatal(err)
				}
				if !ptr.Equal(in.IntraDeploymentMaxNetworkCost, tc.want) || !ptr.Equal(out.IntraDeploymentMaxNetworkCost, tc.want) {
					t.Fatal("limit changed during YAML decoding or conversion back to v1")
				}
				if tc.want != nil {
					*in.DeepCopy().IntraDeploymentMaxNetworkCost = 77
					*out.DeepCopy().IntraDeploymentMaxNetworkCost = 88
					if !ptr.Equal(in.IntraDeploymentMaxNetworkCost, tc.want) || !ptr.Equal(out.IntraDeploymentMaxNetworkCost, tc.want) {
						t.Fatal("DeepCopy shares the M1 limit pointer")
					}
				}
				return
			}
			t.Fatal("NetworkOverhead pluginConfig missing")
		})
	}
}

// ===== END M1/M2 =====
