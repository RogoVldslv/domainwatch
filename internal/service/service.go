package service

type Service struct {
	checker Checker
}

func New(checker Checker) *Service {
	return &Service{checker}
}
