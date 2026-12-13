package domain

type DLQ struct{
	Deadletter Message
	Reason string // This field works as the error field for why the data is placed at DLQ
}