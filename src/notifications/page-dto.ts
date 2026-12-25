import { Transform } from 'class-transformer';
import { IsInt, Max, Min } from 'class-validator';

const toInteger = ({ value }: { value: unknown }) =>
  typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value;

export class PageDto {
  @Transform(toInteger)
  @IsInt()
  @Min(1)
  @Max(2_147_483_647)
  page = 1;

  @Transform(toInteger)
  @IsInt()
  @Min(1)
  @Max(100)
  pageSize = 20;
}
