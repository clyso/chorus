storage "inmem" {}

listener "tcp" {
  address       = "0.0.0.0:{{ .Port }}"
  tls_cert_file = "{{ .CertificatePath }}"
  tls_key_file  = "{{ .KeyPath }}"
}

disable_mlock = true
api_addr      = "https://127.0.0.1:{{ .Port }}"
