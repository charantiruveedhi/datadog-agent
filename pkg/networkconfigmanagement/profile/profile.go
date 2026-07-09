// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

// Package profile defines models, logic, functions to load/parse/manage network device profiles
package profile

import (
	"fmt"
)

// ProfileName identifies a device profile, e.g. one of the DefaultProfiles keys.
type ProfileName string

// Map represents the mapping profile name to profiles from the loaded directory
type Map map[ProfileName]*NCMProfile

// NCMProfile represents the profile with transformed variables such as the commands map for easy access to commands
type NCMProfile struct {
	Name          ProfileName
	Commands      CommandSet
	Redactions    []RedactionRule
	MetadataRules []MetadataRule
}

type CommandSet struct {
	GetVersion *PlainCommand `json:"get_version,omitempty"`
	// Config fetching
	GetRunning *PlainCommand `json:"get_running,omitempty"`
	GetStartup *PlainCommand `json:"get_startup,omitempty"`
	// Config pushing
	PushConfig []Command
}

// GetProfile retrieves the profile from the profile map (by name)
func (pm Map) GetProfile(profileName ProfileName) (*NCMProfile, error) {
	profile, ok := pm[profileName]
	if !ok {
		return nil, fmt.Errorf("profile %q not found", profileName)
	}
	return profile, nil
}

// TODO move the profile map to the component so that it can be injected and
// easily mocked that way.
var profilesOverride Map // for testing only

// GetProfileMap retrieves the map of profiles loaded from the profile folder path given
func GetProfileMap() (Map, error) {
	if profilesOverride != nil {
		return profilesOverride, nil
	}
	return DefaultProfiles, nil
}
