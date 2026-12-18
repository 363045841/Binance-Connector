package server

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"binanceconnector/internal/binance"
	"binanceconnector/internal/protocol"
)

func closedPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	return port
}

func controlRequest(t *testing.T, api *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.RemoteAddr = "127.0.0.1:12000"
	req.Host = "127.0.0.1:8091"
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
	return rec
}

func TestConnectorNetworkAPI(t *testing.T) {
	s := apiSettings(t)
	api := New(binance.New(s, nil), s)
	defer api.Close()

	rec := controlRequest(t, api, http.MethodGet, "/api/v2/connector/network", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET network = %d %s", rec.Code, rec.Body.String())
	}
	var initial struct {
		Data struct {
			Mode string `json:"mode"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &initial); err != nil || initial.Data.Mode != "direct" {
		t.Fatalf("GET network body = %s err=%v", rec.Body.String(), err)
	}

	port := closedPort(t)
	body := `{"mode":"manual","proxy":{"scheme":"http","host":"127.0.0.1","port":` + strconv.Itoa(port) + `}}`
	rec = controlRequest(t, api, http.MethodPut, "/api/v2/connector/network", body)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT network = %d %s", rec.Code, rec.Body.String())
	}
	if s.Network.Config().Mode() != "manual" {
		t.Fatalf("runtime config not updated: %q", s.Network.Config().Mode())
	}
	rec = controlRequest(t, api, http.MethodPost, "/api/v2/connector/network/test", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST test = %d %s", rec.Code, rec.Body.String())
	}
	var tested struct {
		Data struct {
			Status string `json:"status"`
			Stage  string `json:"stage"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tested); err != nil {
		t.Fatal(err)
	}
	if tested.Data.Status != "failed" || tested.Data.Stage != "proxy-connect" {
		t.Fatalf("test result = %s", rec.Body.String())
	}
	rec = controlRequest(t, api, http.MethodPut, "/api/v2/connector/network", `{"mode":"direct"}`)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT direct = %d %s", rec.Code, rec.Body.String())
	}
	rec = controlRequest(t, api, http.MethodPut, "/api/v2/connector/network", `{"mode":"direct","proxy":null}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("PUT invalid = %d %s", rec.Code, rec.Body.String())
	}
	if protocol.InvalidRequest.Status() != http.StatusBadRequest {
		t.Fatal("protocol status catalog changed unexpectedly")
	}
}
