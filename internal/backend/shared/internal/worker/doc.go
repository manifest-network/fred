// Package worker confines a migration to its assigned Linux domain,
// pinned volume and locally qualified rsync runtime. It exposes no
// interface to select a command or move a process between domains.
package worker
