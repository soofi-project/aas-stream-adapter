package cdc

import "testing"

func TestResolveDatabaseName(t *testing.T) {
	tests := []struct {
		name     string
		uri      string
		explicit string
		want     string
		wantErr  bool
	}{
		{
			name:     "explicit wins over URI",
			uri:      "mongodb://host:27017/from-uri",
			explicit: "explicit-db",
			want:     "explicit-db",
		},
		{
			name: "default from URI path",
			uri:  "mongodb://mongoAdmin:mongoPassword@mongo:27017/aas-env?authSource=admin",
			want: "aas-env",
		},
		{
			name:    "no database anywhere",
			uri:     "mongodb://mongo:27017/?authSource=admin",
			wantErr: true,
		},
		{
			name:     "explicit set even when URI has none",
			uri:      "mongodb://mongo:27017",
			explicit: "explicit-db",
			want:     "explicit-db",
		},
		{
			name:    "unparseable URI",
			uri:     "not-a-mongo-uri",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ResolveDatabaseName(tt.uri, tt.explicit)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got db=%q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("ResolveDatabaseName(%q, %q) = %q, want %q", tt.uri, tt.explicit, got, tt.want)
			}
		})
	}
}
