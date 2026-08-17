package handler

import (
	"io"
)

// writeStream копирует данные из reader в writer.
// Вынесено отдельной функцией, чтобы на Этапе 5 (client-side шифрование)
// сюда легко было добавить логику чанкования без раздувания Download().
func writeStream(w io.Writer, r io.Reader) (int64, error) {
	return io.Copy(w, r)
}
