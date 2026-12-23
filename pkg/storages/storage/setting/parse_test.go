package setting

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBoolOptional(t *testing.T) {
	tests := []struct {
		name       string
		settings   map[string]string
		key        string
		defaultVal bool
		want       bool
		wantErr    bool
	}{
		{
			name:       "valid true",
			settings:   map[string]string{"FLAG": "true"},
			key:        "FLAG",
			defaultVal: false,
			want:       true,
		},
		{
			name:       "valid false",
			settings:   map[string]string{"FLAG": "false"},
			key:        "FLAG",
			defaultVal: true,
			want:       false,
		},
		{
			name:       "numeric bool",
			settings:   map[string]string{"FLAG": "1"},
			key:        "FLAG",
			defaultVal: false,
			want:       true,
		},
		{
			name:       "missing key returns default true",
			settings:   map[string]string{"OTHER": "false"},
			key:        "FLAG",
			defaultVal: true,
			want:       true,
		},
		{
			name:       "nil map returns default false",
			settings:   nil,
			key:        "FLAG",
			defaultVal: false,
			want:       false,
		},
		{
			name:       "invalid boolean returns error",
			settings:   map[string]string{"FLAG": "not-a-bool"},
			key:        "FLAG",
			defaultVal: true,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BoolOptional(tt.settings, tt.key, tt.defaultVal)
			if tt.wantErr {
				require.Error(t, err)
				assert.ErrorIs(t, err, strconv.ErrSyntax)
				assert.ErrorContains(t, err, tt.key)
				assert.False(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestIntOptional(t *testing.T) {
	tests := []struct {
		name       string
		settings   map[string]string
		key        string
		defaultVal int
		want       int
		wantErr    bool
	}{
		{
			name:       "valid positive int",
			settings:   map[string]string{"COUNT": "42"},
			key:        "COUNT",
			defaultVal: 10,
			want:       42,
		},
		{
			name:       "valid negative int",
			settings:   map[string]string{"COUNT": "-5"},
			key:        "COUNT",
			defaultVal: 10,
			want:       -5,
		},
		{
			name:       "missing key returns default",
			settings:   map[string]string{},
			key:        "COUNT",
			defaultVal: 7,
			want:       7,
		},
		{
			name:       "invalid int returns error",
			settings:   map[string]string{"COUNT": "abc"},
			key:        "COUNT",
			defaultVal: 7,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := IntOptional(tt.settings, tt.key, tt.defaultVal)
			if tt.wantErr {
				require.Error(t, err)
				assert.ErrorIs(t, err, strconv.ErrSyntax)
				assert.ErrorContains(t, err, tt.key)
				assert.Zero(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestInt(t *testing.T) {
	t.Run("valid int", func(t *testing.T) {
		got, err := Int(map[string]string{"PORT": "5432"}, "PORT")
		require.NoError(t, err)
		assert.Equal(t, 5432, got)
	})

	t.Run("missing key returns required error", func(t *testing.T) {
		got, err := Int(map[string]string{}, "PORT")
		require.Error(t, err)
		assert.ErrorContains(t, err, `setting "PORT" is required`)
		assert.Zero(t, got)
	})

	t.Run("invalid int returns parse error", func(t *testing.T) {
		got, err := Int(map[string]string{"PORT": "invalid"}, "PORT")
		require.Error(t, err)
		assert.ErrorIs(t, err, strconv.ErrSyntax)
		assert.ErrorContains(t, err, "PORT")
		assert.Zero(t, got)
	})
}

func TestInt64Optional(t *testing.T) {
	tests := []struct {
		name       string
		settings   map[string]string
		key        string
		defaultVal int64
		want       int64
		wantErr    error
	}{
		{
			name:       "valid int64 max",
			settings:   map[string]string{"SIZE": strconv.FormatInt(math.MaxInt64, 10)},
			key:        "SIZE",
			defaultVal: 1,
			want:       math.MaxInt64,
		},
		{
			name:       "valid negative int64",
			settings:   map[string]string{"SIZE": "-9000000000"},
			key:        "SIZE",
			defaultVal: 1,
			want:       -9000000000,
		},
		{
			name:       "missing key returns default",
			settings:   nil,
			key:        "SIZE",
			defaultVal: 123456789012,
			want:       123456789012,
		},
		{
			name:       "invalid syntax returns error",
			settings:   map[string]string{"SIZE": "12.5"},
			key:        "SIZE",
			defaultVal: 1,
			wantErr:    strconv.ErrSyntax,
		},
		{
			name:       "overflow returns range error",
			settings:   map[string]string{"SIZE": "999999999999999999999999"},
			key:        "SIZE",
			defaultVal: 1,
			wantErr:    strconv.ErrRange,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Int64Optional(tt.settings, tt.key, tt.defaultVal)
			if tt.wantErr != nil {
				require.Error(t, err)
				assert.ErrorIs(t, err, tt.wantErr)
				assert.ErrorContains(t, err, tt.key)
				assert.Zero(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestFirstDefined(t *testing.T) {
	tests := []struct {
		name     string
		settings map[string]string
		keys     []string
		want     string
	}{
		{
			name:     "returns first matching key in order",
			settings: map[string]string{"A": "first", "B": "second"},
			keys:     []string{"A", "B"},
			want:     "first",
		},
		{
			name:     "skips missing keys",
			settings: map[string]string{"B": "second"},
			keys:     []string{"A", "B", "C"},
			want:     "second",
		},
		{
			name:     "returns empty string if first defined value is empty",
			settings: map[string]string{"A": "", "B": "fallback"},
			keys:     []string{"A", "B"},
			want:     "",
		},
		{
			name:     "returns empty string when no keys match",
			settings: map[string]string{"X": "value"},
			keys:     []string{"A", "B"},
			want:     "",
		},
		{
			name:     "handles nil map and no keys",
			settings: nil,
			keys:     nil,
			want:     "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FirstDefined(tt.settings, tt.keys...)
			assert.Equal(t, tt.want, got)
		})
	}
}
