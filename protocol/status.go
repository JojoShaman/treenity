package protocol

const (
	StatusOK       byte = 0
	StatusGeneral  byte = 1
	StatusClient   byte = 2
	StatusIPC      byte = 3
	StatusShutdown byte = 4
)

type ExitError struct {
	Code int
	Msg  string
}

func (e *ExitError) Error() string { return e.Msg }
