package messageprotocol

type InnerMsgCode byte

const (
	ArticlesBatchCode InnerMsgCode = iota
	YearCandidateCode
	RawAbstractCode
	VocabularyCode
	WordCountCode
	OldArticleCountCode
	NewArticleCountCode
	AverageCode
	EOFCode
	ResultCode
	EnglishCandidateCode
	BioCandidateCode
	ImageCandidateCode
	Q1ResultCode
	Q2ResultCode
	SharedWordCandidateCode
	SharedWordsPartialCode
	Q3ResultCode
	PartialTopCandidateCode
	TopWordsPartialCode
	Q5ResultCode
	// AbortCode viaja por el exchange de control: el cliente se desconectó o su gateway
	// cayó, y cada nodo debe descartar su estado. Lleva el cuerpo vacío.
	AbortCode
)
